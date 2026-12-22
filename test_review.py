"""No network, external services or PersonaMem examples required."""
import unittest
from types import SimpleNamespace
from pmbench import reader, scoring, section


class CharacterCounter:
    """Exercises the boundary logic without claiming real token counts."""
    def __init__(self):
        self.tokenizer = self

    @staticmethod
    def encode(s, **kwargs):
        return SimpleNamespace(offsets=[(i, i+1) for i in range(len(s))])

    count = staticmethod(len)


class ReviewTests(unittest.TestCase):
    def request(self, extra=None, limit=1024):
        public = {"question": "Which color?", "options": "(a) Red (b) Blue"}
        public.update(extra or {})
        config = {"reader": {"sampling": {}, "model": "offline"},
                  "memory": {"read_tokens": limit}}
        return reader.payload(public, "Blue", config, tokenizer=CharacterCounter())

    def test_reject_gold(self):
        with self.assertRaises(ValueError):
            self.request({"correct_answer": "b"})

    def test_memory_boundary(self):
        self.assertTrue(self.request()["messages"][1]["content"].startswith(section.serialize("Blue")))
        with self.assertRaises(ValueError):
            self.request(limit=len(section.serialize("Blue"))-1)

    def test_ambiguous(self):
        self.assertIsNone(scoring.parse_prediction("(a) or (b)"))

    def test_final_answer(self):
        self.assertTrue(scoring.official_score("Options (a) or (b) <final_answer>(b)</final_answer>", "b")[0])

    def test_incomplete(self):
        item = {"question_id": "demo1", "response": "(a)", "status": "complete"}
        result = scoring.aggregate(["demo1", "demo2"], [item], {"demo1": "a"})
        self.assertEqual(result["coverage"], 0.5)
        self.assertIsNone(result["accuracy"])

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            scoring.aggregate(["demo"], [{"question_id": "demo"}]*2, {})


if __name__ == "__main__":
    unittest.main()
