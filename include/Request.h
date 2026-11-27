#ifndef REQUEST_H
#define REQUEST_H

#include <string>
#include <chrono>
#include <thread>
#include <atomic>

enum class RequestState {
    RECEIVED,
    VALIDATING,
    QUEUED,
    PROCESSING,
    COMPLETED,
    THROTTLED,
    FAILED
};

enum class WorkerState {
    IDLE,
    BUSY,
    BLOCKED
};

struct Request {
    int requestId;
    int clientId;
    int priorityTier; // 0 = High, 1 = Med, 2 = Low
    int basePriority;
    std::string taskType;
    int memoryNeeded; // For Banker's Algorithm resource check
    RequestState state;

    std::chrono::steady_clock::time_point arrivalTime;
    std::chrono::steady_clock::time_point queueEnterTime;
    std::chrono::steady_clock::time_point startTime;
    std::chrono::steady_clock::time_point completionTime;

    Request()
        : requestId(0), clientId(0), priorityTier(2), basePriority(2),
          taskType("TICK"), memoryNeeded(1), state(RequestState::RECEIVED) {}

    Request(int reqId, int cId, int priority, const std::string& type, int mem = 1)
        : requestId(reqId), clientId(cId), priorityTier(priority), basePriority(priority),
          taskType(type), memoryNeeded(mem), state(RequestState::RECEIVED) {
        auto now = std::chrono::steady_clock::now();
        arrivalTime = now;
        queueEnterTime = now;
    }
};

struct WorkerContext {
    int workerId;
    std::thread threadHandle;
    WorkerState state;
    int activeRequestId;
    int currentPriority;

    WorkerContext(int id)
        : workerId(id), state(WorkerState::IDLE), activeRequestId(-1), currentPriority(2) {}
};

struct ServerConfig {
    size_t maxQueueCapacity = 15;
    int numWorkerThreads = 4;
    int agingThresholdMs = 500;
    int listeningPort = 8080;
    int totalSystemMemory = 20; // Total memory units for Banker's Algorithm
    bool useMLFQ = true;        // true = MLFQ mode, false = FCFS mode
};

struct MetricsTracker {
    std::atomic<int> totalReceived{0};
    std::atomic<int> totalCompleted{0};
    std::atomic<int> totalThrottled{0};
    std::atomic<int> contextSwitches{0};
    std::atomic<long long> totalWaitTimeMs{0};
    std::atomic<long long> highPriorityWaitMs{0};
    std::atomic<int> highPriorityCount{0};
    std::atomic<long long> lowPriorityWaitMs{0};
    std::atomic<int> lowPriorityCount{0};
};

#endif