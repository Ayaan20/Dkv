CXX      ?= g++
CXXFLAGS ?= -std=c++17 -O2 -Wall -Wextra -Wpedantic -Iinclude -pthread
BIN      := bin

.PHONY: all clean test

all: $(BIN)/kvnode $(BIN)/kvcoord $(BIN)/kvcli $(BIN)/unit

$(BIN):
	@mkdir -p $(BIN)

$(BIN)/kvnode: src/node/main.cpp include/*.h | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/node/main.cpp

$(BIN)/kvcoord: src/coord/main.cpp include/*.h | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/coord/main.cpp

$(BIN)/kvcli: src/client/main.cpp include/*.h | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ src/client/main.cpp

$(BIN)/unit: tests/unit.cpp include/*.h | $(BIN)
	$(CXX) $(CXXFLAGS) -o $@ tests/unit.cpp

test: $(BIN)/unit
	./$(BIN)/unit

clean:
	rm -rf $(BIN) /tmp/dkv-*.wal /tmp/dkv-*.log
