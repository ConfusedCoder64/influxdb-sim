from influxdb_client_3 import InfluxDBClient3

client = InfluxDBClient3(host="http://localhost:8181", token="apiv3_9UrxnUA4yqnvtzELlnOpMdezNf8SjzmfibxkZrc-BRiQ2Mfhzvdj2mh6L12-BuisHJ6QWwfkhYdCUYL7t4W-LQ", database="opcua_data")

# InfluxDB 3 supports InfluxQL for metadata
tables = client.query(query="SHOW MEASUREMENTS")

# Convert to a readable format
for table in tables.to_pandas()['name']:
    print(f"Table found: {table}")