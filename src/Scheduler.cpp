#include "Scheduler.h"
#include <iostream>
#include <iomanip>

Scheduler::Scheduler(const ServerConfig& cfg, MetricsTracker& m)
    : config(cfg), metrics(m), stopFlag(false),
      availableMemory(cfg.totalSystemMemory),
      maxClaim(cfg.numWorkerThreads, cfg.totalSystemMemory / 2),
      allocated(cfg.numWorkerThreads, 0),
      lockHolderWorkerId(-1), lockHolderOriginalPriority(2) {}

size_t Scheduler::getTotalQueuedCount() {
    if (!config.useMLFQ) {
        return fcfsQueue.size();
    }
    return highQueue.size() + medQueue.size() + lowQueue.size();
}

void Scheduler::applyDynamicAging() {
    auto now = std::chrono::steady_clock::now();

    // Promote aged tasks from Low -> Med
    size_t lowSize = lowQueue.size();
    for (size_t i = 0; i < lowSize; ++i) {
        Request r = lowQueue.front();
        lowQueue.pop();
        auto waitedMs = std::chrono::duration_cast<std::chrono::milliseconds>(now - r.queueEnterTime).count();
        if (waitedMs >= config.agingThresholdMs) {
            r.priorityTier = 1;
            r.queueEnterTime = now;
            medQueue.push(r);
            std::cout << "[AGING] Request #" << r.requestId << " promoted Low -> Med\n";
        } else {
            lowQueue.push(r);
        }
    }

    // Promote aged tasks from Med -> High
    size_t medSize = medQueue.size();
    for (size_t i = 0; i < medSize; ++i) {
        Request r = medQueue.front();
        medQueue.pop();
        auto waitedMs = std::chrono::duration_cast<std::chrono::milliseconds>(now - r.queueEnterTime).count();
        if (waitedMs >= config.agingThresholdMs) {
            r.priorityTier = 0;
            r.queueEnterTime = now;
            highQueue.push(r);
            std::cout << "[AGING] Request #" << r.requestId << " promoted Med -> High\n";
        } else {
            medQueue.push(r);
        }
    }
}

bool Scheduler::enqueueRequest(Request req) {
    std::lock_guard<std::mutex> lock(queueMutex);
    metrics.totalReceived++;

    // Bounded Queue Back-Pressure Check
    if (getTotalQueuedCount() >= config.maxQueueCapacity) {
        req.state = RequestState::THROTTLED;
        metrics.totalThrottled++;
        std::cout << "[BACK-PRESSURE] HTTP 429 Throttled Request #" << req.requestId << "\n";
        return false;
    }

    req.state = RequestState::QUEUED;
    req.queueEnterTime = std::chrono::steady_clock::now();

    if (!config.useMLFQ) {
        fcfsQueue.push(req);
    } else {
        if (req.priorityTier == 0) highQueue.push(req);
        else if (req.priorityTier == 1) medQueue.push(req);
        else lowQueue.push(req);
    }

    queueCV.notify_one();
    return true;
}

bool Scheduler::dequeueRequest(Request& req, int workerId) {
    std::unique_lock<std::mutex> lock(queueMutex);

    queueCV.wait(lock, [this]() {
        return stopFlag || getTotalQueuedCount() > 0;
    });

    if (stopFlag && getTotalQueuedCount() == 0) {
        return false;
    }

    if (!config.useMLFQ) {
        req = fcfsQueue.front();
        fcfsQueue.pop();
    } else {
        applyDynamicAging();
        if (!highQueue.empty()) {
            req = highQueue.front();
            highQueue.pop();
        } else if (!medQueue.empty()) {
            req = medQueue.front();
            medQueue.pop();
        } else {
            req = lowQueue.front();
            lowQueue.pop();
        }
    }

    req.state = RequestState::PROCESSING;
    req.startTime = std::chrono::steady_clock::now();
    metrics.contextSwitches++;

    long long waitMs = std::chrono::duration_cast<std::chrono::milliseconds>(req.startTime - req.arrivalTime).count();
    metrics.totalWaitTimeMs += waitMs;

    if (req.basePriority == 0) {
        metrics.highPriorityWaitMs += waitMs;
        metrics.highPriorityCount++;
    } else if (req.basePriority == 2) {
        metrics.lowPriorityWaitMs += waitMs;
        metrics.lowPriorityCount++;
    }

    return true;
}

bool Scheduler::requestMemoryBanker(int workerId, int memUnits) {
    std::lock_guard<std::mutex> lock(bankerMutex);

    if (memUnits > availableMemory) {
        return false;
    }

    // Tentatively allocate
    availableMemory -= memUnits;
    allocated[workerId] += memUnits;

    // Banker's Safety Algorithm Check
    int work = availableMemory;
    std::vector<bool> finish(config.numWorkerThreads, false);
    bool progress = true;

    while (progress) {
        progress = false;
        for (int i = 0; i < config.numWorkerThreads; ++i) {
            int need = maxClaim[i] - allocated[i];
            if (!finish[i] && need <= work) {
                work += allocated[i];
                finish[i] = true;
                progress = true;
            }
        }
    }

    bool safe = true;
    for (bool f : finish) {
        if (!f) safe = false;
    }

    if (!safe) {
        // Rollback unsafe allocation
        availableMemory += memUnits;
        allocated[workerId] -= memUnits;
        std::cout << "[BANKER] Unsafe state prevented for Worker #" << workerId << "\n";
        return false;
    }

    return true;
}

void Scheduler::releaseMemoryBanker(int workerId, int memUnits) {
    std::lock_guard<std::mutex> lock(bankerMutex);
    allocated[workerId] -= memUnits;
    availableMemory += memUnits;
}

void Scheduler::acquireSharedBuffer(int workerId, int taskPriority, std::vector<WorkerContext*>& workers) {
    // Priority Inheritance check before blocking
    if (lockHolderWorkerId != -1 && lockHolderWorkerId != workerId) {
        WorkerContext* holder = workers[lockHolderWorkerId];
        if (taskPriority < holder->currentPriority) {
            std::cout << "[PRIORITY INHERITANCE] Boosting Worker #" << lockHolderWorkerId
                      << " priority from " << holder->currentPriority << " to " << taskPriority << "\n";
            holder->currentPriority = taskPriority;
        }
    }

    sharedBufferMutex.lock();
    lockHolderWorkerId = workerId;
    lockHolderOriginalPriority = workers[workerId]->currentPriority;
}

void Scheduler::releaseSharedBuffer(int workerId, std::vector<WorkerContext*>& workers) {
    workers[workerId]->currentPriority = lockHolderOriginalPriority;
    lockHolderWorkerId = -1;
    sharedBufferMutex.unlock();
}

void Scheduler::shutdown() {
    std::lock_guard<std::mutex> lock(queueMutex);
    stopFlag = true;
    queueCV.notify_all();
}

void Scheduler::printMetricsReport() {
    int completed = metrics.totalCompleted.load();
    double avgWait = completed > 0 ? (double)metrics.totalWaitTimeMs.load() / completed : 0.0;
    double highAvg = metrics.highPriorityCount > 0 ? (double)metrics.highPriorityWaitMs.load() / metrics.highPriorityCount : 0.0;
    double lowAvg = metrics.lowPriorityCount > 0 ? (double)metrics.lowPriorityWaitMs.load() / metrics.lowPriorityCount : 0.0;

    std::cout << "\n================ RT-CRM PERFORMANCE REPORT ================\n";
    std::cout << "Scheduling Mode       : " << (config.useMLFQ ? "MLFQ (3-Tier + Aging)" : "FCFS") << "\n";
    std::cout << "Total Received        : " << metrics.totalReceived.load() << "\n";
    std::cout << "Total Completed       : " << completed << "\n";
    std::cout << "Total Throttled (429) : " << metrics.totalThrottled.load() << "\n";
    std::cout << "Context Switches      : " << metrics.contextSwitches.load() << "\n";
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "Overall Avg Wait (ms) : " << avgWait << "\n";
    std::cout << "High-Prio Avg Wait(ms): " << highAvg << "\n";
    std::cout << "Low-Prio Avg Wait (ms): " << lowAvg << "\n";
    std::cout << "===========================================================\n";
}