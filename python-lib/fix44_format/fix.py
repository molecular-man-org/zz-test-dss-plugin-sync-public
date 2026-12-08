"""FIX 4.4 reading logic in plain Python. NO dataiku import and no third-party package, so it runs and is tested on a laptop.

A FIX message is a list of  tag=value  fields. On the wire the separator is the SOH character (byte 1); in logs and files
people often write | instead, or put one message per line. This reader accepts all of those at once: SOH, | and line breaks
all separate fields. A message starts at tag 8 (BeginString) and ends at tag 10 (CheckSum); one that is cut short (the next
tag 8 or the end of the file comes first) is still returned, with is_complete False.

Limit: a value that itself contains | (the raw data fields 95/96) is split. FIX does not allow SOH inside values.
"""

import codecs
import json
import re

CHUNK_SIZE = 65536  # edit Tim_Personal_SE_Cloud-1796760233
SOH = "\x01"
SEPARATORS = re.compile("[\x01|\r\n]")

# (column name, tag, type) for the header fields every message has.
HEADER_FIELDS = [
    ("BeginString", "8", "string"),
    ("BodyLength", "9", "bigint"),
    ("MsgType", "35", "string"),
    ("SenderCompID", "49", "string"),
    ("TargetCompID", "56", "string"),
    ("MsgSeqNum", "34", "bigint"),
    ("SendingTime", "52", "string"),
    ("CheckSum", "10", "string"),
]
# Names for extra tags people commonly ask for; any other tag is named tag_<number>.
TAG_NAMES = {
    "11": "ClOrdID", "37": "OrderID", "38": "OrderQty", "39": "OrdStatus", "40": "OrdType", "44": "Price", "54": "Side",
    "55": "Symbol", "58": "Text", "59": "TimeInForce", "60": "TransactTime", "150": "ExecType", "151": "LeavesQty",
    "14": "CumQty", "17": "ExecID", "31": "LastPx", "32": "LastQty", "98": "EncryptMethod", "108": "HeartBtInt",
    "453": "NoPartyIDs", "448": "PartyID",
}
MSG_TYPES = {
    "0": "Heartbeat", "1": "TestRequest", "2": "ResendRequest", "3": "Reject", "4": "SequenceReset", "5": "Logout",
    "6": "IOI", "7": "Advertisement", "8": "ExecutionReport", "9": "OrderCancelReject", "A": "Logon", "B": "News",
    "D": "NewOrderSingle", "E": "NewOrderList", "F": "OrderCancelRequest", "G": "OrderCancelReplaceRequest",
    "H": "OrderStatusRequest", "R": "QuoteRequest", "S": "Quote", "V": "MarketDataRequest",
    "W": "MarketDataSnapshotFullRefresh", "X": "MarketDataIncrementalRefresh", "Y": "MarketDataRequestReject",
    "j": "BusinessMessageReject",
}
FIXED_COLUMNS_AFTER = [("msg_type_name", "string"), ("is_complete", "boolean"), ("checksum_ok", "boolean"), ("fields_json", "string")]


def parse_extra_tags(text):
    """'11, 55' -> ['11', '55']. A tag is a positive whole number; anything else is refused with a plain message."""
    tags = []
    for part in (text or "").split(","):
        part = part.strip()
        if not part:
            continue
        if not part.isdigit() or int(part) == 0:
            raise ValueError("extra tag %r is not a tag number; write numbers separated by commas, for example 11,55,54" % part)
        if part not in tags:
            tags.append(part)
    return tags


def _column_name(tag, name, naming):
    return name if naming == "name" else "tag_%s" % tag


def schema(naming="name", extra_tags=()):
    """The columns, in order. naming is "name" (BeginString, ...) or "tag" (tag_8, ...)."""
    if naming not in ("name", "tag"):
        raise ValueError("column naming must be 'name' or 'tag'")
    columns = [{"name": "message_number", "type": "bigint"}]
    for name, tag, kind in HEADER_FIELDS:
        columns.append({"name": _column_name(tag, name, naming), "type": kind})
    columns.append({"name": FIXED_COLUMNS_AFTER[0][0], "type": FIXED_COLUMNS_AFTER[0][1]})
    for tag in extra_tags:
        columns.append({"name": _column_name(tag, TAG_NAMES.get(tag, "tag_%s" % tag), naming), "type": "string"})
    for name, kind in FIXED_COLUMNS_AFTER[1:]:
        columns.append({"name": name, "type": kind})
    return columns


def iter_text(stream, encoding="utf-8"):
    """Yield decoded text chunks of a file-like object (bytes or text). A character cut by a chunk boundary is rebuilt;
    a bad byte becomes a replacement character. An empty file yields nothing."""
    decoder = codecs.getincrementaldecoder(encoding)(errors="replace")
    while True:
        chunk = stream.read(CHUNK_SIZE)
        if not chunk:
            break
        text = chunk if isinstance(chunk, str) else decoder.decode(chunk)
        if text:
            yield text
    tail = decoder.decode(b"", final=True)
    if tail:
        yield tail


def iter_pairs(stream, encoding="utf-8"):
    """Yield (tag, value) for every well-formed field, in file order. Tokens that are not tag=value are skipped; text before
    the tag on the same token (a log time stamp) is ignored."""
    pending = ""
    for text in iter_text(stream, encoding):
        parts = SEPARATORS.split(pending + text)
        pending = parts.pop()
        for token in parts:
            pair = _pair(token)
            if pair:
                yield pair
    pair = _pair(pending)
    if pair:
        yield pair


def _pair(token):
    tag, sep, value = token.partition("=")
    if not sep:
        return None
    tag = tag.strip().rsplit(" ", 1)[-1]
    return (tag, value) if tag.isdigit() else None


def iter_messages(stream, encoding="utf-8"):
    """Yield each message as a list of (tag, value) pairs, split at tag 8 and tag 10."""
    fields = []
    for tag, value in iter_pairs(stream, encoding):
        if tag == "8" and fields:
            yield fields
            fields = []
        fields.append((tag, value))
        if tag == "10":
            yield fields
            fields = []
    if fields:
        yield fields


def checksum_ok(fields, encoding="utf-8"):
    """True when tag 10 equals the sum of the message bytes (up to and including the SOH before tag 10) modulo 256.
    None when the message has no tag 10. A | in a file stands for SOH."""
    if not fields or fields[-1][0] != "10":
        return None
    body = "".join("%s=%s%s" % (tag, value, SOH) for tag, value in fields[:-1])
    total = sum(body.encode(encoding, "replace")) % 256
    return fields[-1][1].strip() == "%03d" % total


def _int(text):
    try:
        return int(text)
    except (TypeError, ValueError):
        return None


def message_row(number, fields, naming="name", extra_tags=(), encoding="utf-8"):
    """One row (a dict keyed by the schema's column names) for one message. The first value of a repeated tag is used."""
    first = {}
    for tag, value in fields:
        first.setdefault(tag, value)
    row = {"message_number": number}
    for name, tag, kind in HEADER_FIELDS:
        value = first.get(tag)
        row[_column_name(tag, name, naming)] = _int(value) if kind == "bigint" else value
    row["msg_type_name"] = MSG_TYPES.get(first.get("35"))
    for tag in extra_tags:
        row[_column_name(tag, TAG_NAMES.get(tag, "tag_%s" % tag), naming)] = first.get(tag)
    row["is_complete"] = bool(fields) and fields[-1][0] == "10"
    row["checksum_ok"] = checksum_ok(fields, encoding)
    row["fields_json"] = json.dumps([[tag, value] for tag, value in fields])
    return row


def read_messages(stream, encoding="utf-8", naming="name", extra_tags=()):
    """Yield one row per message, as the file is read (nothing is held but the message being built)."""
    for number, fields in enumerate(iter_messages(stream, encoding), 1):
        yield message_row(number, fields, naming, extra_tags, encoding)
