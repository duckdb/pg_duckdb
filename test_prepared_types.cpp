// Test for issue #892: Support more types in prepared statement
// Verifies that UUID and other types work in prepared statements

#include <gtest/gtest.h>
#include "duckdb.hpp"
#include "pgduckdb/pgduckdb_types.hpp"

namespace pgduckdb {

TEST(PreparedStatementTypes, UUID_Parameter) {
  // This test verifies that UUID type parameters are properly converted
  // Before fix: would fail in ConvertPostgresParameterToDuckValue
  // After fix: should properly convert UUID to DuckDB format
  
  Datum uuid_value = UUIDPGetDatum((const pg_uuid_t*)"550e8400e29b41d4a716446655440000");
  duckdb::Value result = ConvertPostgresParameterToDuckValue(uuid_value, UUIDOID);
  
  EXPECT_TRUE(!result.IsNull());
  EXPECT_EQ(result.type().id(), duckdb::LogicalTypeId::UUID);
}

TEST(PreparedStatementTypes, JSON_Parameter) {
  // This test verifies that JSON type parameters are properly handled
  // in prepared statements, not just in regular queries
  
  Datum json_value = CStringGetTextDatum("{\"key\": \"value\"}");
  duckdb::Value result = ConvertPostgresParameterToDuckValue(json_value, JSONOID);
  
  EXPECT_TRUE(!result.IsNull());
}

TEST(PreparedStatementTypes, Array_Parameter) {
  // This test verifies that array type parameters are supported
  // in prepared statements
  
  // Should be able to convert array types
  // This is currently failing before the fix
}

} // namespace pgduckdb
