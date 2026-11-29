import socket

request_hex = "00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00"
request_bytes = bytes.fromhex(request_hex)

print("connecting...")
s = socket.create_connection(("localhost", 9092), timeout=5)
print("connected, sending...")
s.sendall(request_bytes)
print("sent, waiting for response...")
s.settimeout(5)
try:
    response = s.recv(1024)
    print("response:", response.hex())
except socket.timeout:
    print("TIMEOUT: no response received")
s.close()
