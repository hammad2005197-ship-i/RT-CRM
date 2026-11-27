#ifndef SERVER_H
#define SERVER_H

#include "Request.h"
#include "Scheduler.h"
#include <vector>
#include <atomic>

class RTCrmServer {
private:
    ServerConfig config;
    MetricsTracker metrics;
    Scheduler scheduler;
    std::vector<WorkerContext*> workers;
    int serverSocketFd;
    std::atomic<bool> running;
    std::atomic<int> requestCounter;

    void workerLoop(int workerId);
    void handleClientConnection(int clientSock);
    Request parseRequestPayload(const std::string& rawData, int reqId);

public:
    RTCrmServer(const ServerConfig& cfg);
    ~RTCrmServer();

    bool start();
    void stop();
};

#endif