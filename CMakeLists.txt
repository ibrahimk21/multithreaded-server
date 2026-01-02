cmake_minimum_required(VERSION 3.10)
project(server-files)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_C_STANDARD 11)

# Compile shared source files
set(SOURCE_FILES segel.c request.c log.c)

# Create Server executable
add_executable(server server.c ${SOURCE_FILES})

# Create Client executable
add_executable(client client.c ${SOURCE_FILES})
# Note: Add other .c files (like log.c or output.c) to the targets above if they are needed.