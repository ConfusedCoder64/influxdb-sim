import time
import threading
from opcua import Client
from influxdb_client_3 import InfluxDBClient3

# --- Configuration ---
OPC_URL = "opc.tcp://localhost:4840"
INFLUX_URL = "http://localhost:8181"
TOKEN = "apiv3_9UrxnUA4yqnvtzELlnOpMdezNf8SjzmfibxkZrc-BRiQ2Mfhzvdj2mh6L12-BuisHJ6QWwfkhYdCUYL7t4W-LQ"
DB_NAME = "opcua_data"
# The folder name that contains all your tanks/machines
ROOT_FOLDER_NAME = "MashTank" # Set to "Objects" or a specific root folder

influx_client = InfluxDBClient3(host=INFLUX_URL, token=TOKEN, database=DB_NAME)

class MasterDiscoveryHandler:
    def __init__(self, node_map, batch_limit=50, flush_interval=5):
        self.node_map = node_map # Maps NodeID -> {"device": "x", "sensor": "y"}
        self.batch_limit = batch_limit
        self.flush_interval = flush_interval
        self.batch = []
        self.device_cache = {} # Organized by device: {"MashTank": {"temp": 60}}
        self.lock = threading.Lock()
        self.last_flush = time.time()

    def flush_data(self):
        with self.lock:
            if self.batch:
                try:
                    influx_client.write(record=self.batch)
                    print(f"\n[FLUSH] Sent {len(self.batch)} points across multiple devices")
                    self.batch = []
                    self.last_flush = time.time()
                except Exception as e:
                    print(f"\n[ERROR] Write failed: {e}")

    def datachange_notification(self, node, val, data):
        node_id = node.nodeid.to_string()
        meta = self.node_map.get(node_id)
        
        if not meta:
            return

        device = meta["device"]
        sensor = meta["sensor"]

        # 1. Update the cache for the specific device
        if device not in self.device_cache:
            self.device_cache[device] = {}
        self.device_cache[device][sensor] = float(val)

        # 2. Build the Line Protocol with Device as a Tag
        timestamp = int(time.time() * 1e9)
        fields = ",".join([f"{k}={v}" for k, v in self.device_cache[device].items()])
        line = f"brewery_data,device={device.replace(' ', '_')} {fields} {timestamp}"
        
        with self.lock:
            self.batch.append(line)
            if len(self.batch) >= self.batch_limit:
                self.flush_data()

def timer_worker(handler):
    while True:
        time.sleep(1)
        if time.time() - handler.last_flush >= handler.flush_interval:
            handler.flush_data()

# --- Main Connection & Discovery ---
opc_client = Client(OPC_URL)
try:
    opc_client.connect()
    print("Connected to OPC UA Server")
    
    # 1. Start at the very top
    objects = opc_client.get_objects_node()
    all_root_children = objects.get_children()
    
    print(f"Found {len(all_root_children)} nodes directly under 'Objects'")

    nodes_to_monitor = {}
    active_node_objects = []

    # 2. Iterate through folders (Devices)
    for device_folder in all_root_children:
        device_name = device_folder.get_browse_name().Name
        
        # Skip the internal Server node
        if device_name == "Server":
            continue
            
        print(f"Scanning Device Folder: {device_name}")
        
        # 3. Get children of this folder
        sensors = device_folder.get_children()
        print(f"  --> Found {len(sensors)} items inside {device_name}")

        for sensor_node in sensors:
            # Check if it's a Variable (data point)
            node_class = sensor_node.get_node_class().name
            sensor_name = sensor_node.get_browse_name().Name
            
            if node_class == "Variable":
                node_id_str = sensor_node.nodeid.to_string()
                nodes_to_monitor[node_id_str] = {
                    "device": device_name,
                    "sensor": sensor_name
                }
                active_node_objects.append(sensor_node)
                print(f"    [OK] Linked Sensor: {sensor_name} ({node_id_str})")
            else:
                print(f"    [SKIP] Found {node_class}: {sensor_name} (Not a Variable)")

    if not active_node_objects:
        print("\n!!! CRITICAL: Discovery finished but zero sensors were mapped !!!")
    else:
        print(f"\nSuccess! Monitoring {len(active_node_objects)} sensors.")

    # --- Start Subscriptions ---
    handler = MasterDiscoveryHandler(nodes_to_monitor)
    
    # Start Timer Thread
    threading.Thread(target=timer_worker, args=(handler,), daemon=True).start()

    sub = opc_client.create_subscription(100, handler)
    for node in active_node_objects:
        sub.subscribe_data_change(node)

    print("\n--- Auto-Discovery Complete. Monitoring Active. ---")
    while True:
        time.sleep(1)

finally:
    opc_client.disconnect()