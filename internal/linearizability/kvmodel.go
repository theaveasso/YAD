package linearizability

type KVInput struct {
	Operation string
	Key       string
	Value     string
}

type KVOutput struct {
	Value string
	Found bool
}

type kvState struct {
	Value string
	Found bool
}

func kvStep(state, input, output any) (bool, any) {
	return true, state
}

var KVModel = Model{
	Partition: func(history []Operation) [][]Operation {
		byKey := map[string][]Operation{}
		var keys []string
		for _, operation := range history {
			key := operation.Input.(KVInput).Key
			if _, seen := byKey[key]; !seen {
				keys = append(keys, key)
			}
			byKey[key] = append(byKey[key], operation)
		}
		var partitions [][]Operation
		for _, key := range keys {
			partitions = append(partitions, byKey[key])
		}
		return partitions
	},
	Init:  func() any { return kvState{} },
	Step:  kvStep,
	Equal: func(stateA, stateB any) bool { return stateA.(kvState) == stateB.(kvState) },
}
