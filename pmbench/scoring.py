"""Evaluator only. Exact official scoring behavior, including full-response fallback."""
import csv
import re

def extract_options(text):
    text = text.lower()
    parens = re.findall(r'\(([a-d])\)', text)
    return set(parens) if parens else set(re.findall(r'\b([a-d])\b', text))

def answer_segment(raw):
    text = raw.strip()
    if "<final_answer>" in text:
        text = text.split("<final_answer>")[-1].strip()
    if text.endswith("</final_answer>"):
        text = text[:-len("</final_answer>")].strip()
    return text

def parse_prediction(raw):
    options = extract_options(answer_segment(raw))
    if len(options) == 1:
        return next(iter(options))
    options = extract_options(raw)
    return next(iter(options)) if len(options) == 1 else None

def official_score(raw, correct_answer):
    correct = correct_answer.lower().strip("() ")
    if correct not in "abcd" or len(correct) != 1:
        raise ValueError("Invalid official gold")
    segment = answer_segment(raw)
    return extract_options(segment) == {correct} or extract_options(raw) == {correct}, segment

def gold_sidecar(path):
    with open(path, encoding="utf-8-sig", newline="") as f:
        return {r["question_id"]: r["correct_answer"] for r in csv.DictReader(f)}

def aggregate(expected, results, gold):
    expected = set(expected)
    if len(results) != len({r["question_id"] for r in results}):
        raise ValueError("Duplicate results")
    if not {r["question_id"] for r in results} <= expected:
        raise ValueError("Unexpected results")
    correct = sum(official_score(r["response"], gold[r["question_id"]])[0] for r in results if r.get("status") == "complete")
    completed = sum(r.get("status") == "complete" for r in results)
    return {"expected": len(expected), "completed": completed, "correct": correct,
            "coverage": completed / len(expected) if expected else 0,
            "accuracy": correct / len(expected) if completed == len(expected) and expected else None,
            "correct_over_planned_lower_bound": correct / len(expected) if expected else 0,
            "complete": completed == len(expected)}
