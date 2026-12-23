"""What the pipeline needs to know about an app's fields before it loads them.

There is no key mapping here on purpose. Physical columns are Knack's immutable field
keys, exactly as they arrive. Labels are editable metadata: a builder may rename a field
at any time, and that must not move its data into a new warehouse column.
"""
from knack_sleuth.models import Application, KnackField

# Field types whose values are not text, so an empty string has to load as NULL -
# otherwise the column types as VARCHAR. The aggregate types (sum/min/max/average/count)
# are connection roll-ups.
NON_TEXT_FIELD_TYPES = frozenset({
    'number', 'currency', 'link', 'date_time', 'auto_increment',
    'count', 'sum', 'min', 'max', 'average', 'equation', 'rating',
    'boolean',
})

# Field types whose values carry Knack's temporary signed download links.
FILE_FIELD_TYPES = frozenset({'file', 'image'})


def non_text_field_keys(app_metadata: Application) -> set[str]:
    """Keys of the fields whose empty strings load as NULL. Keys are unique app-wide."""
    return {
        field.key
        for obj in app_metadata.objects
        for field in obj.fields
        if field.type in NON_TEXT_FIELD_TYPES
    }


def declared_default(field: KnackField) -> bool | None:
    """What Knack shows for a boolean nobody has set, or None.

    Goes in the field catalog and never in a row. A default is an editable setting:
    written into rows, changing it would give every blank record a new SCD2 version
    although nobody edited one.
    """
    if field.type != 'boolean' or field.format is None:
        return None
    default = field.format.model_dump().get('default')
    return default if isinstance(default, bool) else None
