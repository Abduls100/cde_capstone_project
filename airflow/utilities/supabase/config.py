"""Settings for the Supabase (Postgres) ingestion."""

SCHEMA = "cde_capstone_project"
TABLES = ["order_items", "orders", "couriers", "payments", "restaurants", "users"]
CHUNK_SIZE = 50_000
SSM_PARAMETER = "/production/supabase/database/credentials"
DEST_ROOT = "raw/supabase"
