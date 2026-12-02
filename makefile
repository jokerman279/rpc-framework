src=$(wildcard ./*.cpp)
obj=$(patsubst ./%.cpp,./%.o,$(src))
last=$(patsubst ./%.cpp,./%,$(src))

inc_path=./inv
myargs= -Wall -g -pthread

.PHONY: clean ALL del

ALL:$(last)

clean:
	rm -f $(obj) $(last)

del: 
	rm -f $(name)

%:%.o
	g++ $< -o $@

%.o:%.cpp
	g++ -c $< -o $@
