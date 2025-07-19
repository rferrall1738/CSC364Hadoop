import sys
import heapq

#search state
class State:
    def __init__(self, position, dirty):
        self.position = position
        self.dirty = frozenset(dirty)

    def is_goal(self):
        return len(self.dirty) == 0
    
    def __eq__(self, other):
        return self.position == other.position and self.dirty == other.dirty
    
    def __hash__(self):
        return hash((self.position, self.dirty))

#compare objects for pq
    def __lt__(self, other):
        return (self.position, self.dirty) < (other.position, other.dirty)
    

moves = {
    'N': (-1,0),
    'S': (1,0),
    'E': (0,1),
    'W': (0,-1)

}

#function that generates all valid next states from the current state
def next_move(state, walls, rows,columns):
    next_state = []
    cur_row, cur_col = state.position

    for action,(move_row, move_col) in moves.items():
        new_rows, new_columns = cur_row + move_row, cur_col + move_col
        if 0 <= new_rows < rows and 0 <= new_columns < columns and (new_rows, new_columns) not in walls:
            next_state.append((action, State((new_rows, new_columns), state.dirty)))
        
    if state.position in state.dirty:
        new_dirt = set(state.dirty)
        new_dirt.remove(state.position)
        next_state.append(('V', State(state.position, new_dirt)))
    
    return next_state

    

#parses the vacuum text file and returns the setup of the file
def world_traverse(file):
    with open(file, 'r') as f:
        columns = int(f.readline())
        rows = int(f.readline())
        grid = [list(f.readline().strip()) for _ in range(rows)]

        initial = None
        dirt = set()
        walls = set()

        #loop to find start, walls,and dirt
        for r in range(rows):
            for c in range(columns):
                cell = grid[r][c]
                if cell == '@':
                    initial = (r,c)

                elif cell == '*':
                    dirt.add((r,c))
                elif cell == '#':
                    walls.add((r,c))
        return grid, initial, dirt, walls, rows, columns
    
#depth-first search to clean txt files
def dfs(initial_state, walls, columns, rows):

    s = [(initial_state, [])]
    visited = set()
    generated = 1
    expanded = 0

    while s:
        state, path = s.pop()
        if state in visited:
            continue
        visited.add(state)
        expanded += 1

        if state.is_goal():
            return path, generated, expanded
        
        for action, next_state in next_move(state, walls, rows, columns):
            generated += 1
            s.append((next_state, path + [action]))

    return None, generated, expanded


#uniform-cost search to clean txt files
def ucs(initial_state, walls, columns, rows):

    # cost, state, path
    h = [(0, initial_state,[])]
    visited = set()
    generated = 1
    expanded = 0

    while h:
        cost, state, path = heapq.heappop(h)
        if state in visited:
            continue
        visited.add(state)
        expanded +=1

        if state.is_goal():
            return path, generated, expanded
        
        for action, next_state in next_move(state, walls, rows, columns):
            generated +=1
            heapq.heappush(h, (cost+1, next_state, path +[action]))

    return None, generated, expanded

#main entry that takes in arguments and runs the desired algorithm and prints to stdout
def main():
    if len(sys.argv) != 3:
        print("make sure it is: python3 roomba.py [algorithm] [world file]")
        return
    
    algy = sys.argv[1]
    file = sys.argv[2]

    _, initial, dirt, walls, columns, rows = world_traverse(file)
    initial_state = State(initial, dirt)


    if algy == "uniform-cost":
        path, generated, expanded = ucs(initial_state, walls, columns,rows)
    elif algy == "depth-first":
        path, generated, expanded = dfs(initial_state, walls, columns, rows)
    else:
        print("Not a valid algorithm that works with my roomba", algy)
        sys.exit(1)
    if path is None:
        print("Path does not exist")
    else:
        for action in path:
            print(action)
    print(f"{generated} nodes generated")
    print(f"{expanded} nodes expanded")

if __name__ == "__main__":
    main()

