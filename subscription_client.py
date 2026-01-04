import time
from opcua import Client
from influxdb_client_3 import InfluxDBClient3

# --- Configuration ---
OPC_URL = "opc.tcp://localhost:4840"
INFLUX_URL = "http://localhost:8181"
TOKEN = "apiv3_9UrxnUA4yqnvtzELlnOpMdezNf8SjzmfibxkZrc-BRiQ2Mfhzvdj2mh6L12-BuisHJ6QWwfkhYdCUYL7t4W-LQ"
DB_NAME = "opcua_data"

# 1. Initialize InfluxDB
influx_client = InfluxDBClient3(host=INFLUX_URL, token=TOKEN, database=DB_NAME)

# 2. Define the Multi-Handler
class MultiSubscriptionHandler:
    def __init__(self, node_map):
        self.node_map = node_map
        self.cache = {name: 0.0 for name in node_map.values()}

    def datachange_notification(self, node, val, data):
        node_id_str = f"ns={node.nodeid.NamespaceIndex};i={node.nodeid.Identifier}"
        field_name = self.node_map.get(node_id_str, "unknown")
        if "unknown" in field_name:
            return

        # Update the cache with the new value
        self.cache[field_name] = float(val)

        fields = ",".join([f"{name}={value}" for name, value in self.cache.items()])
        line = f"process_data,device=MashTank {fields}"
        
        try:
            # Update if it changes from 0.0
            if all(v != 0.0 for v in self.cache.values()):
                influx_client.write(record=line)
            print(f"Logged -> {field_name}: {val}")
        except Exception as e:
            print(f"Influx Write Error: {e}")

# 3. Execution
client = Client(OPC_URL)
try:
    client.connect()
    print(f"Connected to OPC Server.")

    # Retrieve namespace rather than hardcoding
    uri = "http://example.opcua.server"
    idx = client.get_namespace_index(uri)

    # Find the objects folder
    objects = client.get_objects_node()

    # Look up the nodes by their path: Objects -> MashTank -> temperature
    temp_node = objects.get_child([f"{idx}:MashTank", f"{idx}:temperature"])
    time_node = objects.get_child([f"{idx}:MashTank", f"{idx}:mashTime"])

    # Now map the actual NodeId objects to our labels
    nodes_to_monitor = {
        f"ns={temp_node.nodeid.NamespaceIndex};i={temp_node.nodeid.Identifier}": "temperature",
        f"ns={time_node.nodeid.NamespaceIndex};i={time_node.nodeid.Identifier}": "mashTime"
    }

    handler = MultiSubscriptionHandler(nodes_to_monitor)
    sampling_interval_ms = 100
    # Create subscription (sampling every 200ms)
    sub = client.create_subscription(sampling_interval_ms, handler)

    # Subscribe to each node in our list
    for node_id in nodes_to_monitor:
        node_obj = client.get_node(node_id)
        sub.subscribe_data_change(node_obj)
        print(f"Subscribed to: {node_id}")

    print("\nSystem running. Press Ctrl+C to stop.")
    while True:
        time.sleep(1)

except Exception as e:
    print(f"Client Error: {e}")
finally:
    client.disconnect()
    print("Disconnected.")