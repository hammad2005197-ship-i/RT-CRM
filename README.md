# Real-Time Concurrent Request Manager (RT-CRM)

**Course:** Operating Systems (BSCS 5th Semester - Section CS 5-2)  
**Institution:** Riphah International University, Islamabad  
**Submitted To:** Sir Zeeshan Ali  
**Student Name:** Muhammad Hammad (SAP ID: 65316)
**Student Name:** Muhammad Tawha (SAP ID: 55060)

## Project Overview

RT-CRM is a C++17 multithreaded socket server simulating a High-Frequency Trading (HFT) local exchange engine on `127.0.0.1:8080`. It implements core OS concurrency and resource management mechanisms:

- **3-Tier Multilevel Feedback Queue (MLFQ):** Priority-based task routing (`0 = High`, `1 = Med`, `2 = Low`) with **Dynamic Task Aging** (`400ms` threshold) to prevent starvation.
- **Bounded Memory Back-Pressure:** Strictly bounds queue capacity (`N_max = 15`) and returns HTTP `429 TOO_MANY_REQUESTS` throttling responses during burst spikes.
- **Deadlock Avoidance (Banker's Algorithm):** Validates safe system memory state before granting buffer allocations to worker threads.
- **Priority Inheritance Protocol:** Prevents priority inversion by temporarily boosting the priority of a low-priority worker holding a shared mutex needed by a high-priority task.

## Build & Run Instructions (Linux / Ubuntu WSL)

### 1. Compile Server and Client

```bash
g++ -std=c++17 -Iinclude src/*.cpp -o rt_crm_server -pthread
```bash
g++ -std=c++17 -Iinclude src/*.cpp -o rt_crm_server -pthread
g++ -std=c++17 client/client.cpp -o rt_crm_client -pthread
```

## Group Members
* **Muhammad Hammad** (SAP ID: 65316)
* **Muhammad Tawha** (SAP ID: 55060)

  ## Contributors
