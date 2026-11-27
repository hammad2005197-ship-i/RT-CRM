#include "Server.h"
#include <iostream>
#include <sstream>
#include <cstring>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

RTCrmServer::RTCrmServer(const ServerConfig& cfg)
    : config(cfg), scheduler(cfg, metrics), serverSocketFd(-1),
      running(false), requestCounter(0) {}

RTCrmServer::~RTCrmServer() {
    stop();
    for (auto* w : workers) {
        delete w;
    }
}

Request RTCrmServer::parseRequestPayload(const std::string& rawData, int reqId) {
    // Expected format: "CLIENT_ID|PRIORITY|TASK_TYPE|MEM_UNITS"
    // Example: "101|0|TRADE_EXEC|2"
    std::stringstream ss(rawData);
    std::string token;
    int clientId = 1;
    int priority = 2;
    std::string taskType = "MARKET_TICK";
    int memUnits = 1;

    if (std::getline(ss, token, '|')) clientId = std::stoi(token);
    if (std::getline(ss, token, '|')) priority = std::stoi(token);
    if (std::getline(ss, token, '|')) taskType = token;
    if (std::getline(ss, token, '|')) memUnits = std::stoi(token);

    if (priority < 0 || priority > 2) priority = 2;
    if (memUnits < 1) memUnits = 1;

    return Request(reqId, clientId, priority, taskType, memUnits);
}

void RTCrmServer::workerLoop(int workerId) {
    WorkerContext* ctx = workers[workerId];

    while (running) {
        Request req;
        ctx->state = WorkerState::IDLE;
        ctx->activeRequestId = -1;

        if (!scheduler.dequeueRequest(req, workerId)) {
            break; // Server shutting down
        }

        ctx->state = WorkerState::BUSY;
        ctx->activeRequestId = req.requestId;
        ctx->currentPriority = req.priorityTier;

        // Banker's Algorithm safety check before allocating memory
        while (running && !scheduler.requestMemoryBanker(workerId, req.memoryNeeded)) {
            ctx->state = WorkerState::BLOCKED;
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        ctx->state = WorkerState::BUSY;

        // Acquire shared buffer with Priority Inheritance protection
        scheduler.acquireSharedBuffer(workerId, req.priorityTier, workers);

        std::cout << "[WORKER #" << workerId << "] Processing Req #" << req.requestId
                  << " | Prio: " << req.priorityTier
                  << " | Type: " << req.taskType << "\n";

        // Simulate High-Frequency Trading execution workload
        int workTimeMs = (req.priorityTier == 0) ? 30 : (req.priorityTier == 1 ? 80 : 150);
        std::this_thread::sleep_for(std::chrono::milliseconds(workTimeMs));

        scheduler.releaseSharedBuffer(workerId, workers);
        scheduler.releaseMemoryBanker(workerId, req.memoryNeeded);

        req.completionTime = std::chrono::steady_clock::now();
        req.state = RequestState::COMPLETED;
        metrics.totalCompleted++;
    }
}

void RTCrmServer::handleClientConnection(int clientSock) {
    char buffer[1024] = {0};
    ssize_t bytesRead = read(clientSock, buffer, sizeof(buffer) - 1);

    if (bytesRead > 0) {
        std::string payload(buffer, bytesRead);
        // Remove trailing newline if present
        while (!payload.empty() && (payload.back() == '\n' || payload.back() == '\r')) {
            payload.pop_back();
        }

        if (payload == "SHUTDOWN") {
            std::string resp = "SERVER_SHUTTING_DOWN\n";
            send(clientSock, resp.c_str(), resp.size(), 0);
            close(clientSock);
            stop();
            return;
        }

        int reqId = ++requestCounter;
        try {
            Request req = parseRequestPayload(payload, reqId);
            bool accepted = scheduler.enqueueRequest(req);

            std::string response;
            if (accepted) {
                response = "HTTP/1.1 202 ACCEPTED | ReqID=" + std::to_string(reqId) + "\n";
            } else {
                response = "HTTP/1.1 429 TOO_MANY_REQUESTS (Back-Pressure Throttle) | ReqID=" + std::to_string(reqId) + "\n";
            }
            send(clientSock, response.c_str(), response.size(), 0);
        } catch (...) {
            std::string errResp = "HTTP/1.1 400 INVALID_PAYLOAD\n";
            send(clientSock, errResp.c_str(), errResp.size(), 0);
        }
    }

    close(clientSock);
}

bool RTCrmServer::start() {
    serverSocketFd = socket(AF_INET, SOCK_STREAM, 0);
    if (serverSocketFd < 0) {
        std::cerr << "Error creating socket\n";
        return false;
    }

    int opt = 1;
    setsockopt(serverSocketFd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in serverAddr{};
    serverAddr.sin_family = AF_INET;
    serverAddr.sin_port = htons(config.listeningPort);
    inet_pton(AF_INET, "127.0.0.1", &serverAddr.sin_addr); // Exclusive localhost binding

    if (bind(serverSocketFd, (struct sockaddr*)&serverAddr, sizeof(serverAddr)) < 0) {
        std::cerr << "Bind failed on 127.0.0.1:" << config.listeningPort << "\n";
        return false;
    }

    if (listen(serverSocketFd, 64) < 0) {
        std::cerr << "Listen failed\n";
        return false;
    }

    running = true;

    // Launch fixed Worker Thread Pool at startup
    for (int i = 0; i < config.numWorkerThreads; ++i) {
        WorkerContext* ctx = new WorkerContext(i);
        workers.push_back(ctx);
        ctx->threadHandle = std::thread(&RTCrmServer::workerLoop, this, i);
    }

    std::cout << "=========================================================\n";
    std::cout << " RT-CRM Server Started on 127.0.0.1:" << config.listeningPort << "\n";
    std::cout << " Mode: " << (config.useMLFQ ? "MLFQ (3-Tier + Aging)" : "FCFS")
              << " | Workers: " << config.numWorkerThreads
              << " | MaxQueue: " << config.maxQueueCapacity << "\n";
    std::cout << "=========================================================\n";

    while (running) {
        sockaddr_in clientAddr{};
        socklen_t clientLen = sizeof(clientAddr);
        int clientSock = accept(serverSocketFd, (struct sockaddr*)&clientAddr, &clientLen);

        if (clientSock < 0) {
            if (!running) break;
            continue;
        }

        handleClientConnection(clientSock);
    }

    return true;
}

void RTCrmServer::stop() {
    if (!running.exchange(false)) return;

    if (serverSocketFd >= 0) {
        shutdown(serverSocketFd, SHUT_RDWR);
        close(serverSocketFd);
        serverSocketFd = -1;
    }

    scheduler.shutdown();

    for (auto* w : workers) {
        if (w->threadHandle.joinable()) {
            w->threadHandle.join();
        }
    }

    scheduler.printMetricsReport();
}