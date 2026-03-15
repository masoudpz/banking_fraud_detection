"""Utilities for exporting and evaluating Spark Random Forest debug trees."""

from __future__ import annotations

import re


_LTE_PATTERN = re.compile(r"feature (\d+) <= ([^\s]+)$")
_IN_SET_PATTERN = re.compile(r"feature (\d+) in \{(.+)\}$")
_PREDICT_PATTERN = re.compile(r"Predict:\s*([^\s]+)$")
_TREE_HEADER_PATTERN = re.compile(r"Tree \d+ \(weight [^)]+\):$")


def _leading_spaces(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _next_non_empty_index(lines: list[str], start_index: int) -> int:
    index = start_index
    while index < len(lines) and not lines[index].strip():
        index += 1
    return index


def _parse_condition(stripped_line: str) -> dict:
    condition = stripped_line[len("If (") : -1]
    lte_match = _LTE_PATTERN.match(condition)
    if lte_match:
        return {
            "type": "internal",
            "split_type": "lte",
            "feature_index": int(lte_match.group(1)),
            "threshold": float(lte_match.group(2)),
        }

    in_set_match = _IN_SET_PATTERN.match(condition)
    if in_set_match:
        values = [
            float(raw_value.strip())
            for raw_value in in_set_match.group(2).split(",")
            if raw_value.strip()
        ]
        return {
            "type": "internal",
            "split_type": "in_set",
            "feature_index": int(in_set_match.group(1)),
            "values": values,
        }

    raise ValueError(f"Unsupported Random Forest condition: {condition}")


def _parse_node(lines: list[str], index: int) -> tuple[dict, int]:
    index = _next_non_empty_index(lines, index)
    if index >= len(lines):
        raise ValueError("Unexpected end of tree while parsing node.")

    line = lines[index]
    stripped_line = line.strip()

    predict_match = _PREDICT_PATTERN.match(stripped_line)
    if predict_match:
        return {
            "type": "leaf",
            "prediction": float(predict_match.group(1)),
        }, index + 1

    if not stripped_line.startswith("If (") or not stripped_line.endswith(")"):
        raise ValueError(f"Expected tree decision node, got: {stripped_line}")

    node = _parse_condition(stripped_line)
    node_indent = _leading_spaces(line)

    left_child, next_index = _parse_node(lines, index + 1)
    next_index = _next_non_empty_index(lines, next_index)
    if next_index >= len(lines):
        raise ValueError("Unexpected end of tree while parsing else branch.")

    else_line = lines[next_index]
    else_indent = _leading_spaces(else_line)
    stripped_else = else_line.strip()
    if else_indent != node_indent or not stripped_else.startswith("Else ("):
        raise ValueError(f"Expected matching else branch, got: {stripped_else}")

    right_child, next_index = _parse_node(lines, next_index + 1)
    node["left"] = left_child
    node["right"] = right_child
    return node, next_index


def parse_random_forest_debug_string(debug_string: str) -> list[dict]:
    """Parse Spark's RandomForestClassificationModel debug string into trees."""
    trees: list[dict] = []
    lines = debug_string.splitlines()
    index = 0

    while index < len(lines):
        stripped_line = lines[index].strip()
        if not _TREE_HEADER_PATTERN.match(stripped_line):
            index += 1
            continue

        tree, next_index = _parse_node(lines, index + 1)
        trees.append(tree)
        index = next_index

    return trees


def evaluate_random_forest_tree(node: dict, vector: list[float]) -> float:
    """Evaluate one exported tree and return its leaf prediction."""
    if node["type"] == "leaf":
        return float(node["prediction"])

    feature_index = int(node["feature_index"])
    feature_value = vector[feature_index] if feature_index < len(vector) else 0.0
    split_type = node["split_type"]

    if split_type == "lte":
        next_node = node["left"] if feature_value <= float(node["threshold"]) else node["right"]
        return evaluate_random_forest_tree(next_node, vector)

    if split_type == "in_set":
        values = {float(value) for value in node.get("values", [])}
        next_node = node["left"] if feature_value in values else node["right"]
        return evaluate_random_forest_tree(next_node, vector)

    raise ValueError(f"Unsupported split type: {split_type}")
