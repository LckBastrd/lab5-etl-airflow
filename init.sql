CREATE TABLE IF NOT EXISTS fuel_transactions (
    transaction_id TEXT PRIMARY KEY,
    station_id INT,
    dock_bay SMALLINT,
    dock_level TEXT,
    ship_name TEXT,
    franchise TEXT,
    captain_name TEXT,
    species TEXT,
    fuel_type TEXT,
    fuel_units REAL,
    price_per_unit NUMERIC(8,2),
    total_cost NUMERIC(12,2),
    services TEXT[],
    is_emergency BOOLEAN,
    visited_at TIMESTAMPTZ,
    arrival_date DATE,
    coords_x DOUBLE PRECISION,
    coords_y DOUBLE PRECISION,
    loaded_at TIMESTAMPTZ DEFAULT NOW(),
    source_file TEXT
);

CREATE TABLE IF NOT EXISTS processed_files (
    filename TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ DEFAULT NOW()
);
