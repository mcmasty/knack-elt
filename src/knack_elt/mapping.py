"""What the pipeline needs to know about an app's fields before it loads them.

There is no key mapping here on purpose. Physical columns are Knack's immutable field
keys, exactly as they arrive. Labels are editable metadata: a builder may rename a field
at any time, and that must not move its data into a new warehouse column.
"""
from typing import Any

from knack_sleuth.models import Application

# Field types whose values are numeric (or, for date_time, non-textual) and so must
# have empty strings nulled before load — otherwise the column types as VARCHAR.
# The aggregate types (sum/min/max/average/count) are connection roll-ups.
NUMERIC_FIELD_TYPES = frozenset({
    'number', 'currency', 'link', 'date_time', 'auto_increment',
    'count', 'sum', 'min', 'max', 'average', 'equation', 'rating',
})


def field_cleaning_rules(app_metadata: Application) -> tuple[set[str], dict[str, Any]]:
    """The numeric-ish field keys, and field key -> declared default for booleans.

    Field keys are unique across an app, so neither needs to be split by object.
    """
    numeric_fields = set()
    default_values = {}
    for obj in app_metadata.objects:
        for field in obj.fields:
            if field.type in NUMERIC_FIELD_TYPES:
                numeric_fields.add(field.key)
            if field.type == 'boolean' and field.format and hasattr(field.format, '__dict__'):
                # `default` is an extra field on the model, so read it from the dump.
                format_dict = field.format.model_dump()
                if 'default' in format_dict:
                    default_values[field.key] = format_dict['default']
    return numeric_fields, default_values
