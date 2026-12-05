package exchangecore

import "testing"

func TestPersistenceWorkloadLifecycleRemainsExecutable(t *testing.T) {
	scenario, _ := FindScenario("persistence_margin")
	scenario = scenario.WithScale(ScaleSmoke)
	workload, err := GenerateWorkload(DefaultGeneratorConfig(scenario.Plan, 23))
	if err != nil {
		t.Fatal(err)
	}
	executor := newBookExecutor(
		0,
		1,
		scenario.Plan.Symbols,
		recommendedOrderPoolCapacities(workload),
		1,
		"",
	)
	for _, command := range workload.Fill {
		if err := executor.execute(command); err != nil {
			t.Fatal(err)
		}
	}
	for _, command := range workload.Benchmark {
		if err := executor.execute(command); err != nil {
			t.Fatalf(
				"execute failed seq=%d kind=%s id=%d symbol=%d active=%v order=%v err=%v",
				command.Seq,
				command.Kind,
				command.OrderID,
				command.Symbol,
				executor.active[command.OrderID],
				func() bool {
					_, ok := executor.books[command.Symbol].OpenOrder(command.OrderID)
					return ok
				}(),
				err,
			)
		}
	}
}
