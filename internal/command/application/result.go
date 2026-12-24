package application

import (
	"iot/internal/command"
	"iot/internal/contracts"
)

type ResultTx interface {
	LockResult(id, tenant string, result contracts.CommandResult) (command.Command, bool, error)
	SaveResult(command.Record, command.Decision) error
}

func Acknowledge(tx ResultTx, id, tenant, device string, result contracts.CommandResult) (command.Record, command.Decision, error) {
	locked, same, err := tx.LockResult(id, tenant, result)
	if err != nil {
		return command.Record{}, command.Decision{}, err
	}
	decision, err := locked.Acknowledge(tenant, device, result, same)
	if err != nil {
		return command.Record{}, command.Decision{}, err
	}
	record := locked.Snapshot()
	if decision.Event != "" {
		if err := tx.SaveResult(record, decision); err != nil {
			return command.Record{}, command.Decision{}, err
		}
	}
	return record, decision, nil
}
