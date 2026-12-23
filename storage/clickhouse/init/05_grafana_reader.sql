CREATE USER IF NOT EXISTS grafana_reader
IDENTIFIED WITH sha256_password BY {grafana_reader_password:String};

GRANT SELECT ON traffic.traffic_metrics TO grafana_reader;
GRANT SELECT ON traffic.traffic_density TO grafana_reader;
GRANT SELECT ON traffic.signal_states TO grafana_reader;
GRANT SELECT ON traffic.control_events TO grafana_reader;

CREATE SETTINGS PROFILE IF NOT EXISTS grafana_reader_profile
SETTINGS readonly = 1,
max_execution_time CHANGEABLE_IN_READONLY
TO grafana_reader;
