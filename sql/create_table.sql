CREATE TABLE bookmate_user_aggregate
(
    puid String PRIMARY KEY,
    audition_count Int64,
    avg_hours Float32
)
ENGINE = MergeTree()
