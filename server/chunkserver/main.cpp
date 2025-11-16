#include <grpcpp/ext/proto_server_reflection_plugin.h>
#include <grpcpp/grpcpp.h>
#include <grpcpp/health_check_service_interface.h>

#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include "absl/flags/flag.h"
#include "absl/flags/parse.h"
#include "absl/log/initialize.h"
#include "absl/strings/str_format.h"
#include "chunkserver_service_impl.hpp"
#include "grpcfs.grpc.pb.h"

using grpc::Channel;
using grpc::ClientContext;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::Status;
using grpcfs::HeartbeatRequest;
using grpcfs::HeartbeatResponse;
using grpcfs::Master;

ABSL_FLAG(uint16_t, port, 9001, "Chunkserver port for the service");
ABSL_FLAG(std::string, master_address, "localhost:50051",
          "Master server address");
ABSL_FLAG(std::string, data_dir, "/tmp/grpcfs_chunkserver",
          "Directory to store chunks");
ABSL_FLAG(int, heartbeat_interval_s, 5, "Heartbeat interval in seconds");

// MasterClient is responsible for communication from the chunkserver to the
// master.
class MasterClient {
public:
  explicit MasterClient(std::shared_ptr<Channel> channel)
      : stub_(Master::NewStub(channel)) {}

  // Sends a heartbeat message to the master server.
  void SendHeartbeat(const std::string &chunkserver_address) {
    HeartbeatRequest request;
    request.set_chunkserver_address(chunkserver_address);
    // TODO: scan the data_dir to find
    // actual free space and existing chunk handles.
    request.set_space_free(1024 * 1024 * 1024); // 1 GB free for now

    HeartbeatResponse response;
    ClientContext context;

    Status status = stub_->Heartbeat(&context, request, &response);

    if (!status.ok()) {
      std::cerr << "Heartbeat RPC failed: " << status.error_message()
                << std::endl;
    }
  }

private:
  std::unique_ptr<Master::Stub> stub_;
};

// Runs in a background thread to periodically send heartbeats.
void HeartbeatLoop(const std::string &master_address,
                   const std::string &self_address, int interval_s) {
  MasterClient master_client(
      grpc::CreateChannel(master_address, grpc::InsecureChannelCredentials()));

  while (true) {
    std::cout << "Sending heartbeat to master at " << master_address
              << std::endl;
    master_client.SendHeartbeat(self_address);
    std::this_thread::sleep_for(std::chrono::seconds(interval_s));
  }
}

// Starts and runs the main gRPC server for the chunkserver.
void RunServer(uint16_t port, const std::string &data_dir) {
  std::string server_address = absl::StrFormat("0.0.0.0:%d", port);
  ChunkserverServiceImpl service(data_dir);

  grpc::EnableDefaultHealthCheckService(true);
  grpc::reflection::InitProtoReflectionServerBuilderPlugin();
  ServerBuilder builder;
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);

  std::unique_ptr<Server> server(builder.BuildAndStart());
  std::cout << "Chunkserver listening on " << server_address << std::endl;

  server->Wait();
}

int main(int argc, char **argv) {
  absl::ParseCommandLine(argc, argv);
  absl::InitializeLog();

  uint16_t port = absl::GetFlag(FLAGS_port);
  std::string self_address = absl::StrFormat("localhost:%d", port);
  std::string master_address = absl::GetFlag(FLAGS_master_address);
  std::string data_dir = absl::GetFlag(FLAGS_data_dir);
  int heartbeat_interval = absl::GetFlag(FLAGS_heartbeat_interval_s);

  // Start heartbeat thread.
  std::thread heartbeat_thread(HeartbeatLoop, master_address, self_address,
                               heartbeat_interval);
  heartbeat_thread.detach(); // We don't need to join it.

  // Start the chunkserver gRPC service.
  RunServer(port, data_dir);

  return 0;
}
