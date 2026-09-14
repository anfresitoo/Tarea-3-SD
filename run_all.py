import subprocess
import time
import requests
import json

sizes = ["2mb", "5mb", "10mb"]
policies = ["allkeys-lru", "allkeys-lfu"]
distributions = ["zipf", "uniform"]

results = []

print("Starting experiments...")

def run_cmd(cmd):
    subprocess.run(cmd, shell=True, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

for dist in distributions:
    for size in sizes:
        for policy in policies:
            print(f"Running: Dist={dist}, Size={size}, Policy={policy}")
            
            # Configure Redis
            run_cmd(f'docker exec redis_cache redis-cli CONFIG SET maxmemory {size}')
            run_cmd(f'docker exec redis_cache redis-cli CONFIG SET maxmemory-policy {policy}')
            run_cmd('docker exec redis_cache redis-cli FLUSHALL')
            
            # Reset Metrics
            run_cmd('docker restart metrics_service')
            time.sleep(3) # Wait for uvicorn to start
            
            # Run Traffic
            run_cmd(f'docker exec -e DISTRIBUTION={dist} -e RATE=50 traffic_generator python main.py')
            
            # Get Stats
            try:
                r = requests.get("http://localhost:8002/api/stats")
                stats = r.json()
                stats['distribution'] = dist
                stats['size'] = size
                stats['policy'] = policy
                results.append(stats)
            except Exception as e:
                print(f"Error getting stats: {e}")

# Save to file
with open("results.json", "w") as f:
    json.dump(results, f, indent=4)

print("Done! Wrote to results.json")
