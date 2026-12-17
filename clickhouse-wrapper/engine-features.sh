#!/bin/sh
# Prints what the server binary in this image offers, by name: functions, table engines and table
# functions, database engines, formats, data types, settings, and the optional parts it was built
# with. The Dockerfile runs it on the upstream binary and on Railway's build of it, and fails the
# build if a name is gone.
set -eu
for table in functions table_functions table_engines database_engines formats data_type_families \
             aggregate_function_combinators settings merge_tree_settings; do
  clickhouse-local --query "SELECT '$table', name FROM system.$table FORMAT TSV"
done
clickhouse-local --query "SELECT 'built with', name FROM system.build_options WHERE name LIKE 'USE\\_%' AND value NOT IN ('', '0', 'OFF') FORMAT TSV"
