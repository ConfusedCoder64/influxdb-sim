import time
from opcua import Client
from influxdb_client_3 import InfluxDBClient3

# =========================
# CONFIGURATION
# =========================
OPCUA_URL = "opc.tcp://localhost:4840"
INFLUX_URL = "http://localhost:8181"
TOKEN = "apiv3_9UrxnUA4yqnvtzELlnOpMdezNf8SjzmfibxkZrc-BRiQ2Mfhzvdj2mh6L12-BuisHJ6QWwfkhYdCUYL7t4W-LQ"
DATABASE = "opcua_data"

# =========================
# INITIALIZE CLIENTS
# =========================
# The influxdb3 library uses a slightly different constructor
influx_client = InfluxDBClient3(
    host="http://localhost:8181",
    token=TOKEN,
    database=DATABASE
)

opc_client = Client(OPCUA_URL)

try:
    opc_client.connect()
    print("Connected to OPC UA and InfluxDB 3")

    # Node discovery (simplified)
    objects = opc_client.get_objects_node()
    mash_tank = objects.get_child(["2:MashTank"]) # Using path is often cleaner
    temp_node = mash_tank.get_child(["2:temperature"])
    time_node = mash_tank.get_child(["2:mashTime"])
    #print("Collected temp and mash_time.")

    while True:
        # Read
        temp_val = temp_node.get_value()
        time_val = time_node.get_value()

        # Write using influxdb3 library
        # Measurement, Tags, and Fields
        influx_client.write(
            record=f"process_data,device=MashTank01 temperature={float(temp_val)},mashTime={time_val}"
        )

        print(f"Logged to InfluxDB 3: {temp_val}°C")

except Exception as e:
    print(f"Error: {e}")

finally:
    opc_client.disconnect()
    print("Cleanly disconnected")