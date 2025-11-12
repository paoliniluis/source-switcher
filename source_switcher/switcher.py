from __future__ import annotations
from typing import Any, Dict, List, Tuple, Optional
from copy import deepcopy
from rich import print
import uuid

from .client import MetabaseClient


def remap_parameter_mappings(parameter_mappings: List[Dict[str, Any]], field_mapping: Dict[int, int]) -> List[Dict[str, Any]]:
    """Remap field IDs in parameter_mappings targets."""
    new_mappings = []
    for pm in parameter_mappings:
        pm_copy = deepcopy(pm)
        target = pm_copy.get("target")
        if isinstance(target, list) and len(target) >= 2 and target[0] == "dimension":
            dimension = target[1]
            if isinstance(dimension, list) and len(dimension) >= 3 and dimension[0] == "field" and isinstance(dimension[1], int):
                old_field_id = dimension[1]
                new_field_id = field_mapping.get(old_field_id, old_field_id)
                pm_copy["target"][1][1] = new_field_id
        new_mappings.append(pm_copy)
    return new_mappings


def generate_param_id() -> str:
    """Generate a random parameter ID like '431e0d86'."""
    return uuid.uuid4().hex[:8]


def remap_param_fields(param_fields: Dict[str, List[Dict[str, Any]]], field_mapping: Dict[int, int]) -> Dict[str, List[Dict[str, Any]]]:
    """Remap field IDs in param_fields field objects."""
    new_param_fields = {}
    for param_id, fields in param_fields.items():
        new_fields = []
        for field in fields:
            field_copy = deepcopy(field)
            fid = field_copy.get("id")
            if isinstance(fid, int):
                field_copy["id"] = field_mapping.get(fid, fid)
            new_fields.append(field_copy)
        new_param_fields[param_id] = new_fields
    return new_param_fields


class MetadataIndex:
    def __init__(self, db_meta: Dict[str, Any]):
        self.tables_by_schema_and_name: Dict[Tuple[Optional[str], str], Dict[str, Any]] = {}
        self.fields_by_path: Dict[Tuple[Optional[str], str, str], Dict[str, Any]] = {}
        for table in db_meta.get("tables", []):
            schema = table.get("schema")
            name = table.get("name")
            self.tables_by_schema_and_name[(schema, name)] = table
            for field in table.get("fields", []):
                field_name = field.get("name")
                self.fields_by_path[(schema, name, field_name)] = field

    def find_field(self, schema: Optional[str], table: str, field: str) -> Optional[Dict[str, Any]]:
        return self.fields_by_path.get((schema, table, field))

    def find_table(self, schema: Optional[str], table: str) -> Optional[Dict[str, Any]]:
        return self.tables_by_schema_and_name.get((schema, table))


def extract_used_field_ids(card: Dict[str, Any]) -> List[int]:
    dataset_query = card.get("dataset_query") or {}
    query = dataset_query.get("query") or {}
    used: List[int] = []

    def visit(node: Any):
        if isinstance(node, dict):
            if node.get("field") is not None and isinstance(node.get("field"), list):
                arr = node.get("field")
                if len(arr) >= 2 and isinstance(arr[1], int):
                    used.append(arr[1])
            for v in node.values():
                visit(v)
        elif isinstance(node, list):
            if len(node) >= 2 and node[0] == "field" and isinstance(node[1], int):
                used.append(node[1])
            for v in node:
                visit(v)

    visit(query)
    return sorted(set(used))


def build_field_path_map(client: MetabaseClient, field_ids: List[int]) -> Dict[int, Tuple[Optional[str], str, str]]:
    id_to_path: Dict[int, Tuple[Optional[str], str, str]] = {}
    for fid in field_ids:
        f = client.get_field(fid)
        table = f.get("table")
        schema = table.get("schema") if table else None
        table_name = table.get("name") if table else None
        field_name = f.get("name")
        if table_name and field_name:
            id_to_path[fid] = (schema, table_name, field_name)
    return id_to_path


def build_table_id_to_path(db_meta: Dict[str, Any]) -> Dict[int, Tuple[Optional[str], str]]:
    mapping: Dict[int, Tuple[Optional[str], str]] = {}
    for table in db_meta.get("tables", []):
        table_id = table.get("id")
        if table_id is not None:
            mapping[table_id] = (table.get("schema"), table.get("name"))
    return mapping


def collect_source_field_ids(dataset_query: Dict[str, Any]) -> List[int]:
    """Gather ints referenced under 'source-field' in MBQL."""
    ids: List[int] = []
    query = (dataset_query or {}).get("query") or {}

    def visit(node: Any):
        if isinstance(node, dict):
            for k, v in node.items():
                if k == "source-field" and isinstance(v, int):
                    ids.append(v)
                visit(v)
        elif isinstance(node, list):
            for v in node:
                visit(v)

    visit(query)
    return sorted(set(ids))


def transform_dataset_query(
    dataset_query: Dict[str, Any],
    source_paths: Dict[int, Tuple[Optional[str], str, str]],
    target_index: MetadataIndex,
    target_db_id: int,
    source_table_id_to_path: Optional[Dict[int, Tuple[Optional[str], str]]] = None,
) -> Dict[str, Any]:
    dq = deepcopy(dataset_query)
    dq["database"] = target_db_id

    # Build reverse lookup: path -> target field id
    path_to_target_field_id: Dict[Tuple[Optional[str], str, str], int] = {}
    for path, _ in {(path, fid) for fid, path in source_paths.items()}:
        target_field = target_index.find_field(*path)
        if target_field:
            path_to_target_field_id[path] = target_field["id"]

    # Map top-level source table if present
    query_obj = dq.get("query") or {}
    if source_table_id_to_path and isinstance(query_obj.get("source-table"), int):
        src_tid = query_obj.get("source-table")
        path = source_table_id_to_path.get(src_tid)
        if path:
            tgt_table = target_index.find_table(path[0], path[1])
            if tgt_table:
                query_obj["source-table"] = tgt_table.get("id")
                dq["query"] = query_obj

    # Direct mapping: source_field_id -> target_field_id
    source_field_id_to_target: Dict[int, int] = {}
    for fid, path in source_paths.items():
        tgt_field = target_index.find_field(*path)
        if tgt_field:
            source_field_id_to_target[fid] = tgt_field["id"]

    def replace(node: Any) -> Any:
        if isinstance(node, list):
            if len(node) >= 2 and node[0] == "field" and isinstance(node[1], int):
                fid = node[1]
                path = source_paths.get(fid)
                if path and path in path_to_target_field_id:
                    transformed_tail = [replace(v) for v in node[2:]]
                    return ["field", path_to_target_field_id[path]] + transformed_tail
            return [replace(v) for v in node]
        if isinstance(node, dict):
            new_obj: Dict[str, Any] = {}
            for k, v in node.items():
                if k == "source-field" and isinstance(v, int):
                    mapped = source_field_id_to_target.get(v)
                    new_obj[k] = mapped if mapped is not None else v
                else:
                    new_obj[k] = replace(v)
            return new_obj
        return node

    dq["query"] = replace(dq.get("query"))
    return dq


def switch_question(
    client: MetabaseClient,
    source_db_id: int,
    target_db_id: int,
    question_id: int,
    collection_id: Optional[object] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    # 1) Duplicate the question to preserve original
    original_card = client.fetch_card(question_id)
    cloned_card = client.duplicate_card(question_id)
    print(f"[cyan]Cloned original question to ID {cloned_card['id']}")

    # 2) Build metadata indices
    src_meta = client.list_tables(source_db_id)
    tgt_meta = client.list_tables(target_db_id)
    target_index = MetadataIndex(tgt_meta)
    src_table_id_to_path = build_table_id_to_path(src_meta)

    # 3) Extract used field IDs
    used_field_ids = extract_used_field_ids(original_card)
    extra_source_field_ids = collect_source_field_ids(original_card.get("dataset_query"))
    all_field_ids = sorted(set(used_field_ids + extra_source_field_ids))
    id_to_path = build_field_path_map(client, all_field_ids)

    # 4) Transform dataset_query
    new_dq = transform_dataset_query(
        dataset_query=original_card.get("dataset_query"),
        source_paths=id_to_path,
        target_index=target_index,
        target_db_id=target_db_id,
        source_table_id_to_path=src_table_id_to_path,
    )

    if dry_run:
        print("[yellow]Dry-run: would create new question with transformed dataset_query")
        return {"id": None, "dataset_query": new_dq}

    # 5) Create new question
    payload = {
        "name": f"{original_card.get('name')} (switched to DB {target_db_id})",
        "description": original_card.get("description"),
        "dataset_query": new_dq,
        "display": original_card.get("display"),
        "visualization_settings": original_card.get("visualization_settings") or {},
    }

    # Destination collection: if explicit int provided, use it; otherwise preserve original.
    if isinstance(collection_id, int) and collection_id > 0:
        payload["collection_id"] = collection_id
    else:
        ocid = original_card.get("collection_id")
        if isinstance(ocid, int) and ocid > 0:
            payload["collection_id"] = ocid

    new_card = client.create_card(payload)
    return new_card


def _clean_dashcard_for_update(dc: Dict[str, Any]) -> Dict[str, Any]:
    """
    Return a new dict with only allowed dashcard keys.
    Must include a unique 'id' (negative for new cards) to satisfy validator.
    Drop keys whose values are None.
    """
    allowed = {
        "id", "card_id", "row", "col", "size_x", "size_y",
        "dashboard_tab_id", "parameter_mappings", "series",
        "inline_parameters", "visualization_settings", "action_id",
    }
    out: Dict[str, Any] = {}
    for k in allowed:
        if k in dc and dc[k] is not None:
            out[k] = dc[k]
    out.setdefault("series", [])
    out.setdefault("inline_parameters", [])
    out.setdefault("parameter_mappings", [])
    out.setdefault("visualization_settings", {})
    return out


def switch_dashboard(
    client: MetabaseClient,
    source_db_id: int,
    target_db_id: int,
    dashboard_id: int,
    collection_id: Optional[object] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    # 1) Fetch the original dashboard
    original_dashboard = client.fetch_dashboard(dashboard_id)
    print(f"[cyan]Fetched dashboard '{original_dashboard.get('name')}' with {len(original_dashboard.get('dashcards', []))} cards and {len(original_dashboard.get('tabs', []))} tabs")

    # 2) Build metadata indices
    src_meta = client.list_tables(source_db_id)
    tgt_meta = client.list_tables(target_db_id)
    target_index = MetadataIndex(tgt_meta)

    # 3) Collect field IDs from parameter_mappings and param_fields
    all_field_ids: List[int] = []
    original_param_fields = original_dashboard.get("param_fields", {}) or {}

    for dashcard in original_dashboard.get("dashcards", []):
        for pm in dashcard.get("parameter_mappings", []):
            target = pm.get("target")
            if isinstance(target, list) and len(target) >= 2 and target[0] == "dimension":
                dimension = target[1]
                if isinstance(dimension, list) and len(dimension) >= 3 and dimension[0] == "field" and isinstance(dimension[1], int):
                    all_field_ids.append(dimension[1])

    for fields in original_param_fields.values():
        for field in fields:
            fid = field.get("id")
            if isinstance(fid, int):
                all_field_ids.append(fid)

    field_mapping: Dict[int, int] = {}
    if all_field_ids:
        id_to_path = build_field_path_map(client, all_field_ids)
        for fid, path in id_to_path.items():
            tgt_field = target_index.find_field(*path)
            if tgt_field:
                field_mapping[fid] = tgt_field["id"]

    # Snapshot tabs to recreate
    original_tabs = original_dashboard.get("tabs", []) or []
    old_tab_key: List[Tuple[int, str, int]] = []
    for tab in original_tabs:
        old_tab_key.append((tab.get("id"), tab.get("name"), tab.get("position", 0)))

    # 4) Switch each question in dashcards
    card_id_mapping: Dict[int, int] = {}
    for dashcard in original_dashboard.get("dashcards", []):
        card_id = dashcard.get("card_id")
        if card_id:
            new_card = switch_question(
                client=client,
                source_db_id=source_db_id,
                target_db_id=target_db_id,
                question_id=card_id,
                collection_id=collection_id,
                dry_run=dry_run,
            )
            if not dry_run:
                card_id_mapping[card_id] = new_card["id"]

    if dry_run:
        print("[yellow]Dry-run: would create new dashboard with switched cards and tabs")
        return {"id": None}

    # 5) Create new (empty) dashboard
    dashboard_payload = {
        "name": f"{original_dashboard.get('name')} (switched to DB {target_db_id})",
        "description": original_dashboard.get("description"),
    }
    if isinstance(collection_id, int) and collection_id > 0:
        dashboard_payload["collection_id"] = collection_id

    new_dashboard = client.create_dashboard(dashboard_payload)

    # 6) First PUT to create tabs using negative IDs (-2, -3, ...)
    new_tabs: List[Dict[str, Any]] = []
    next_neg_tab = -2
    for _, name, position in old_tab_key:
        new_tabs.append({"id": next_neg_tab, "name": name, "position": position})
        next_neg_tab -= 1

    if new_tabs:
        client.update_dashboard(new_dashboard["id"], {"tabs": new_tabs})

    # Re-fetch to get real tab IDs
    fresh = client.fetch_dashboard(new_dashboard["id"])
    assigned_tabs = fresh.get("tabs", []) or []
    lookup = {(t.get("name"), t.get("position", 0)): t.get("id") for t in assigned_tabs}

    tab_id_mapping: Dict[int, int] = {}
    for old_id, name, position in old_tab_key:
        new_int_id = lookup.get((name, position))
        if new_int_id is not None and old_id is not None:
            tab_id_mapping[old_id] = new_int_id

    # 7) Prepare parameters
    original_parameters = original_dashboard.get("parameters", []) or []
    param_id_mapping: Dict[str, str] = {}
    new_parameters: List[Dict[str, Any]] = []
    new_param_fields: Dict[str, List[Dict[str, Any]]] = {}

    for param in original_parameters:
        old_id = param.get("id")
        new_id = generate_param_id()
        param_id_mapping[old_id] = new_id
        p = deepcopy(param)
        p["id"] = new_id
        new_parameters.append(p)

    if original_param_fields:
        remapped_param_fields = remap_param_fields(original_param_fields, field_mapping)
        for old_param_id, fields in remapped_param_fields.items():
            new_param_id = param_id_mapping.get(old_param_id, old_param_id)
            new_param_fields[new_param_id] = fields

    # 8) Clean and transform dashcards — assign unique negative IDs
    updated_dashcards: List[Dict[str, Any]] = []
    next_neg_dc = -1000  # keep separate space from tab IDs
    for dashcard in original_dashboard.get("dashcards", []) or []:
        dc = deepcopy(dashcard)

        # Map to new card ids
        old_card_id = dc.get("card_id")
        if old_card_id and old_card_id in card_id_mapping:
            dc["card_id"] = card_id_mapping[old_card_id]

        # Map to new tab id (fallback to first tab if any)
        old_tab_id = dc.get("dashboard_tab_id")
        if old_tab_id and old_tab_id in tab_id_mapping:
            dc["dashboard_tab_id"] = tab_id_mapping[old_tab_id]
        elif assigned_tabs:
            dc["dashboard_tab_id"] = assigned_tabs[0]["id"]

        # Remap parameter mappings and pm.card_id
        pm_copy = remap_parameter_mappings(dc.get("parameter_mappings", []), field_mapping)
        for pm in pm_copy:
            old_param_id = pm.get("parameter_id")
            pm["parameter_id"] = param_id_mapping.get(old_param_id, old_param_id)
            old_pm_card_id = pm.get("card_id")
            if old_pm_card_id and old_pm_card_id in card_id_mapping:
                pm["card_id"] = card_id_mapping[old_pm_card_id]
        dc["parameter_mappings"] = pm_copy

        # Assign a unique negative ID for the new dashcard
        dc["id"] = next_neg_dc
        next_neg_dc -= 1

        # Drop None values and allowlist keys
        dc_clean = _clean_dashcard_for_update(dc)
        updated_dashcards.append(dc_clean)

    # 9) Final PUT with dashcards, parameters, and optional param_fields
    update_payload: Dict[str, Any] = {
        "dashcards": updated_dashcards,
        "parameters": new_parameters,
    }
    if new_param_fields:
        update_payload["param_fields"] = new_param_fields

    client.update_dashboard(new_dashboard["id"], update_payload)

    print(f"[green]Created new dashboard with {len(updated_dashcards)} cards and {len(assigned_tabs)} tabs")
    return new_dashboard
