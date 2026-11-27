#ifndef SCHEDULER_H
#define SCHEDULER_H

#include "Request.h"
#include <queue>
#include <vector>
#include <mutex>
#include <condition_variable>

class Scheduler {
private:
    ServerConfig config;
    MetricsTracker& metrics;

    std::queue<Request> highQueue; // Priority 0
    std::queue<Request> medQueue;  // Priority 1
    std::queue<Request> lowQueue;  // Priority 2
    std::queue<Request> fcfsQueue; // Used when useMLFQ == false

    std::mutex queueMutex;
    std::condition_variable queueCV;
    bool stopFlag;

    // Banker's Algorithm state
    int availableMemory;
    std::vector<int> maxClaim;
    std::vector<int> allocated;
    std::mutex bankerMutex;

    // Priority Inheritance state
    std::mutex sharedBufferMutex;
    int lockHolderWorkerId;
    int lockHolderOriginalPriority;

    size_t getTotalQueuedCount();
    void applyDynamicAging();

public:
    Scheduler(const ServerConfig& cfg, MetricsTracker& m);

    bool enqueueRequest(Request req);
    bool dequeueRequest(Request& req, int workerId);

    // Deadlock Avoidance (Banker's Algorithm)
    bool requestMemoryBanker(int workerId, int memUnits);
    void releaseMemoryBanker(int workerId, int memUnits);

    // Priority Inheritance Protocol
    void acquireSharedBuffer(int workerId, int taskPriority, std::vector<WorkerContext*>& workers);
    void releaseSharedBuffer(int workerId, std::vector<WorkerContext*>& workers);

    void shutdown();
    void printMetricsReport();
};

#endif