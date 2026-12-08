"""The adapter between DSS and the FIX parser in python-lib/fix44_format/fix.py (which has no dataiku import)."""

from dataiku.customformat import Formatter, FormatExtractor

from fix44_format import fix


class Fix44FormatFormatter(Formatter):
    def __init__(self, config, plugin_config):
        Formatter.__init__(self, config, plugin_config)
        self.config = config

    def get_format_extractor(self, stream, schema=None):
        return Fix44FormatExtractor(stream, self.config)


class Fix44FormatExtractor(FormatExtractor):
    def __init__(self, stream, config):
        FormatExtractor.__init__(self, stream)
        self.naming = config.get("column_naming") or "name"
        self.extra = fix.parse_extra_tags(config.get("extra_tags"))
        self.rows = fix.read_messages(stream, encoding=config.get("encoding") or "utf-8", naming=self.naming, extra_tags=self.extra)

    def read_schema(self):
        return fix.schema(self.naming, self.extra)

    def read_row(self):
        return next(self.rows, None)
