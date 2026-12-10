CXX = g++
CXXFLAGS = -std=c++17 -Wall -Wextra -Werror -O2 -pthread $(EXTRA_CXXFLAGS)
LDFLAGS = -pthread $(EXTRA_LDFLAGS)

SRCS = src/main.cpp src/resp.cpp src/db.cpp src/pool.cpp
OBJS = $(SRCS:.cpp=.o)
TARGET = async-redis

all: $(TARGET)

$(TARGET): $(OBJS)
	$(CXX) $(CXXFLAGS) -o $@ $^ $(LDFLAGS)

src/%.o: src/%.cpp
	$(CXX) $(CXXFLAGS) -c -o $@ $<

clean:
	rm -f $(TARGET) $(OBJS)

.PHONY: all clean
