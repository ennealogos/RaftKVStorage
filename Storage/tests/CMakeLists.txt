add_executable(storageTest storageTest.cpp)
target_link_libraries(storageTest PRIVATE storage)
target_compile_options(storageTest PRIVATE -Wall -Wextra -Wpedantic)

add_test(NAME storageTest COMMAND storageTest)