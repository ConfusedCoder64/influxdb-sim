from opcua import Client

url = "opc.tcp://localhost:4840"
client = Client(url)

try:
    client.connect()
    # Get the 'Objects' node (the standard root for all data)
    objects = client.get_objects_node()
    
    print("--- Available Root Folders ---")
    for child in objects.get_children():
        # Get the name of the node
        name = child.get_browse_name().Name
        # Get the NodeID (so you know how to address it)
        node_id = child.nodeid.to_string()
        
        # Skip the internal 'Server' folder
        if name != "Server":
            print(f"Folder Name: {name}  |  NodeID: {node_id}")
finally:
    client.disconnect()