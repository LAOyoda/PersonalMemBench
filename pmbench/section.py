"""One serialization contract for packing, Reader construction and dispatch."""
from functools import lru_cache

OPEN = '<historical_memory>\n'
CLOSE = '\n</historical_memory>\n\n'


def serialize(body):
    return OPEN + body + CLOSE


class ReaderRequest(dict):
    """Local proof; attributes are never serialized into the provider payload."""
    def __init__(self, value, *, body, suffix, method):
        super().__init__(value)
        self.memory_body, self.suffix, self.method = body, suffix, method

    def proof(self):
        return {'body': self.memory_body, 'suffix': self.suffix, 'method': self.method}


@lru_cache(maxsize=4)
def tokenizer_for(expected_hash):
    from .tokens import V4Tokenizer
    return V4Tokenizer(expected_hash=expected_hash)


def validate(request, tokenizer, config):
    if not isinstance(request, ReaderRequest):
        raise ValueError('Reader dispatch requires a serialized memory proof')
    section = serialize(request.memory_body)
    messages = request['messages']
    if len(messages) != 2 or messages[1]['role'] != 'user' or messages[1]['content'] != section + request.suffix:
        raise ValueError('Reader memory proof/payload mismatch')
    encoded = tokenizer.tokenizer.encode(messages[1]['content'], add_special_tokens=False)
    in_message = sum(a < len(section) and b > 0 for a, b in encoded.offsets)
    count = tokenizer.count(section)
    if request.method != 'full_history' and max(count, in_message) > config['memory']['read_tokens']:
        raise ValueError('Complete Reader memory section exceeds V4 read budget')
    return {'memory_body_tokens': tokenizer.count(request.memory_body),
            'memory_section_tokens': count, 'memory_section_tokens_in_message': in_message,
            'memory_budget_exempt': request.method == 'full_history'}
