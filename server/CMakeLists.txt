add_executable(grpcfs_master
  master/main.cpp
  master/master_service_impl.cpp
)

# to include the generated pb headers
target_include_directories(grpcfs_master PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")

target_link_libraries(grpcfs_master
    PRIVATE
    grpcfs_grpc_proto
    absl::check
    absl::flags
    absl::flags_parse
    absl::log
    absl::log_initialize
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF}
)

add_executable(grpcfs_chunkserver
  chunkserver/main.cpp
  chunkserver/chunkserver_service_impl.cpp  
)

# to include the generated pb headers
target_include_directories(grpcfs_chunkserver PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")

target_link_libraries(grpcfs_chunkserver
    PRIVATE
    grpcfs_grpc_proto
    absl::check
    absl::flags
    absl::flags_parse
    absl::log
    absl::log_initialize
    ${_REFLECTION}
    ${_GRPC_GRPCPP}
    ${_PROTOBUF_LIBPROTOBUF}
)
