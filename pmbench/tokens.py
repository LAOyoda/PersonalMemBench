from .common import ROOT, file_hash
import regex
from .section import serialize

class V4Tokenizer:
    metric = "deepseek-v4-official-tokenizer-content-v1"
    def __init__(self, path=None, expected_hash=None):
        from tokenizers import Tokenizer
        self.path = path or ROOT / "vendor/tokenizer/files/deepseek_v4_tokenizer/tokenizer.json"
        self.sha256 = file_hash(self.path)
        if expected_hash is not None and self.sha256 != expected_hash:
            raise ValueError("Tokenizer drift")
        self.tokenizer = Tokenizer.from_file(str(self.path))

    def count(self, text):
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)

    def prefix(self, text, budget):
        if budget < 0:
            raise ValueError("Negative token budget")
        if self.count(text) <= budget:
            return text
        # Offsets preserve the exact original text (no decode/re-encode changes).
        encoded = self.tokenizer.encode(text, add_special_tokens=False)
        if budget == 0:
            return ""
        limit = encoded.offsets[budget - 1][1]
        ends = [0] + [m.end() for m in regex.finditer(r'\X', text) if m.end() <= limit]
        while ends:
            candidate = text[:ends.pop()]
            if self.count(candidate) <= budget:
                return candidate
        return ''

    def pack(self, chunks, budget):
        if self.count(serialize('')) > budget:
            raise ValueError('Budget cannot contain the empty memory section')
        out = ""
        for chunk in chunks:
            candidate = out + ("\n\n" if out else "") + chunk
            if self.count(serialize(candidate)) > budget:
                # Restrict the search using real token offsets, then shrink at
                # grapheme boundaries. Never subtract a fixed wrapper allowance.
                # BPE lengths need not be monotonic: every returned string is
                # measured after the final serialization.
                capped = self.prefix(candidate, budget)
                ends = [0] + [m.end() for m in regex.finditer(r'\X', candidate) if m.end() <= len(capped)]
                while ends:
                    body = candidate[:ends.pop()]
                    if self.count(serialize(body)) <= budget:
                        return body
                raise ValueError('No legal memory prefix')
            out = candidate
        return out
