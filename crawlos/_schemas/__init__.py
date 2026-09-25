# Placeholder schema in the system database table definitions; each engine's schema_translate_map rewrites it to the real schema (a sentinel, not "crawlos", to avoid clashing with a user's real "crawlos" schema).
SCHEMA_PLACEHOLDER = "__crawlos_placeholder_schema__"
