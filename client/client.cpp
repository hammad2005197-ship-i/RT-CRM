#include <iostream>
#include <string>
#include <vector>
#include <thread>
#include <chrono>
#include <cstring>
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/socket.h>

std::string sendPayload(const std::string& payload) {
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return "SOCKET_ERROR";

    sockaddr_in servAddr{};
    servAddr.sin_family = AF_INET;
    servAddr.sin_port = htons(8080);
    inet_pton(AF_INET, "127.0.0.1", &servAddr.sin_addr);

    if (connect(sock, (struct sockaddr*)&servAddr, sizeof(servAddr)) < 0) {
        close(sock);
        return "CONNECTION_FAILED (Is server running?)";
    }

    send(sock, payload.c_str(), payload.size(), 0);

    char buffer[1024] = {0};
    ssize_t bytesRead = read(sock, buffer, sizeof(buffer) - 1);
    close(sock);

    if (bytesRead > 0) {
        std::string resp(buffer, bytesRead);
        while (!resp.empty() && (resp.back() == '\n' || resp.back() == '\r')) {
            resp.pop_back();
        }
        return resp;
    }
    return "EMPTY_RESPONSE";
}

int main(int argc, char* argv[]) {
    if (argc > 1 && std::string(argv[1]) == "--stop") {
        std::cout << "Sending SHUTDOWN signal to server...\n";
        std::cout << "Server Reply: " << sendPayload("SHUTDOWN") << "\n";
        return 0;
    }

    std::cout << "=== Starting HFT Burst Traffic Simulation (30 Concurrent Requests) ===\n";

    std::vector<std::thread> clientThreads;

    for (int i = 1; i <= 30; ++i) {
        clientThreads.emplace_back([i]() {
            int priority = 2;
            std::string taskType = "HISTORICAL_ANALYTICS";
            int memUnits = 2;

            // Mix of Low (2), Med (1), and High (0) priority tasks
            if (i % 5 == 0) {
                priority = 0;
                taskType = "HFT_TRADE_EXEC";
                memUnits = 3;
            } else if (i % 2 == 0) {
                priority = 1;
                taskType = "ORDER_BOOK_SYNC";
                memUnits = 2;
            }

            std::string payload = std::to_string(100 + i) + "|" +
                                  std::to_string(priority) + "|" +
                                  taskType + "|" +
                                  std::to_string(memUnits);

            std::string response = sendPayload(payload);
            std::cout << "[Client #" << i << " | Prio " << priority << "] -> " << response << "\n";
        });

        // Slight stagger (10ms) to create realistic burst waves
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    for (auto& t : clientThreads) {
        if (t.joinable()) t.join();
    }

    std::cout << "=== Burst Simulation Complete ===\n";
    std::cout << "Tip: Run './client --stop' after workers finish to view the Server Performance Report.\n";
    return 0;
}