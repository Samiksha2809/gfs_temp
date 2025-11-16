add_executable(grpcfs_client
    main.cpp
    fuse_client.cpp
)

# to include the generated pb headers
target_include_directories(grpcfs_client PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")

# find fuse using pkgconfig
find_package(PkgConfig REQUIRED)
pkg_check_modules(FUSE REQUIRED fuse3)

# Add the FUSE include directory to our client executable
target_include_directories(grpcfs_client PRIVATE ${FUSE_INCLUDE_DIRS})

target_link_libraries(grpcfs_client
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
    ${FUSE_LIBRARIES}
)
