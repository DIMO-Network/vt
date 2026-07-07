package celcondition

import (
	"fmt"
	"strings"
	"sync"

	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/DIMO-Network/vt/internal/services/triggersrepo"
	"github.com/DIMO-Network/vt/internal/signals"
	"github.com/google/cel-go/cel"
	celtypes "github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/jftuga/geodist"
)

const (
	CostLimit               = 1_000
	InterruptCheckFrequency = 1000
)

// previousVarPrefix is the shared prefix of every CEL variable that carries a
// prior signal/event snapshot: previousValue, previousValueNumber,
// previousValueString, previousSource (signals) and previousName,
// previousDurationNs, previousMetadata (events). A compiled condition that
// references none of them is not a transition condition, so the evaluator can
// skip the signal_history / last-fire KV read that supplies those inputs and
// evaluate against a zero previous value with identical results.
const previousVarPrefix = "previous"

// Compiled bundles a compiled CEL program with statically-derived metadata the
// evaluator uses to skip work on the hot path. ReferencesPrevious is computed
// once here (an AST walk) so per-signal evaluation is a bool check, not a walk.
type Compiled struct {
	Program            cel.Program
	ReferencesPrevious bool
}

// Prepare compiles a trigger condition and returns the program plus the
// transition-condition flag. This is the entry point the webhook cache uses;
// PrepareCondition / PrepareSignalCondition / PrepareEventCondition remain for
// validation and tests that only need the program.
func Prepare(serviceName, celCondition, valueType string) (Compiled, error) {
	switch {
	case triggersrepo.IsSignalService(serviceName):
		prg, ast, err := compileSignalCondition(celCondition, valueType)
		if err != nil {
			return Compiled{}, err
		}
		return Compiled{Program: prg, ReferencesPrevious: referencesPreviousValue(ast)}, nil
	case triggersrepo.IsEventService(serviceName):
		prg, ast, err := compileEventCondition(celCondition)
		if err != nil {
			return Compiled{}, err
		}
		return Compiled{Program: prg, ReferencesPrevious: referencesPreviousValue(ast)}, nil
	default:
		return Compiled{}, fmt.Errorf("unknown service name: %s", serviceName)
	}
}

// referencesPreviousValue reports whether the type-checked AST reads any
// previous* variable. On any introspection failure it conservatively returns
// true so the evaluator never skips a KV read that a transition condition
// depends on - correctness before the optimization.
func referencesPreviousValue(ast *cel.Ast) bool {
	if ast == nil {
		return true
	}
	checked, err := cel.AstToCheckedExpr(ast)
	if err != nil {
		return true
	}
	for _, r := range checked.GetReferenceMap() {
		if strings.HasPrefix(r.GetName(), previousVarPrefix) {
			return true
		}
	}
	return false
}

// cel.NewEnv allocates several MB per call (type checker, registry,
// declarations). We previously built a fresh env per trigger compile, which
// blew the heap when populating the cache. Envs are immutable after
// construction and safe to share across goroutines, so we build one per
// schema (signal / event) and reuse it for every Compile/Program call.
var (
	signalEnv     = sync.OnceValues(buildSignalEnv)
	eventEnvOnce  = sync.OnceValues(buildEventEnv)
)

func buildSignalEnv() (*cel.Env, error) {
	return cel.NewEnv(
		cel.Variable("valueNumber", cel.DynType),
		cel.Variable("valueString", cel.StringType),
		cel.Variable("value", cel.DynType),
		cel.Variable("value.latitude", cel.DynType),
		cel.Variable("value.longitude", cel.DynType),
		cel.Variable("value.hdop", cel.DynType),
		geoDistanceOpt(),
		// source is the signal's origin string (e.g. device address); it is
		// populated from signal.Source (a string) at eval time, so it must be
		// declared StringType. Declaring it DoubleType made any condition
		// referencing source fail type-checking at prepare time.
		cel.Variable("source", cel.StringType),
		cel.Variable("previousValueNumber", cel.DoubleType),
		cel.Variable("previousValueString", cel.StringType),
		cel.Variable("previousValue", cel.DynType),
		cel.Variable("previousValue.latitude", cel.DynType),
		cel.Variable("previousValue.longitude", cel.DynType),
		cel.Variable("previousValue.hdop", cel.DynType),
		cel.Variable("previousSource", cel.StringType),
		cel.CrossTypeNumericComparisons(true),
	)
}

func buildEventEnv() (*cel.Env, error) {
	return cel.NewEnv(
		cel.Variable("source", cel.StringType),
		cel.Variable("name", cel.StringType),
		cel.Variable("durationNs", cel.DynType),
		cel.Variable("metadata", cel.StringType),
		cel.Variable("previousSource", cel.StringType),
		cel.Variable("previousName", cel.StringType),
		cel.Variable("previousDurationNs", cel.DynType),
		cel.Variable("previousMetadata", cel.StringType),
		cel.CrossTypeNumericComparisons(true),
	)
}

func PrepareCondition(serviceName, celCondition string, valueType string) (cel.Program, error) {
	switch {
	case triggersrepo.IsSignalService(serviceName):
		return PrepareSignalCondition(celCondition, valueType)
	case triggersrepo.IsEventService(serviceName):
		return PrepareEventCondition(celCondition)
	default:
		return nil, fmt.Errorf("unknown service name: %s", serviceName)
	}
}

func PrepareEventCondition(celCondition string) (cel.Program, error) {
	prg, _, err := compileEventCondition(celCondition)
	return prg, err
}

func compileEventCondition(celCondition string) (cel.Program, *cel.Ast, error) {
	env, err := eventEnvOnce()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build event CEL env: %w", err)
	}
	ast, issues := env.Compile(celCondition)
	if issues != nil && issues.Err() != nil {
		return nil, nil, issues.Err()
	}
	prg, err := env.Program(ast)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to program CEL expression: %w", err)
	}
	vars := map[string]any{
		"source":             "",
		"name":               "",
		"durationNs":         0,
		"metadata":           "",
		"previousSource":     "",
		"previousName":       "",
		"previousDurationNs": 0,
		"previousMetadata":   "",
	}

	out, _, err := prg.Eval(vars)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to evaluate CEL condition: %w", err)
	}
	if out.Type() != celtypes.BoolType {
		return nil, nil, fmt.Errorf("output type is not bool: %s", out.Type())
	}
	return prg, ast, nil
}

func EvaluateEventCondition(prg cel.Program, event *vss.Event, previousEvent *vss.Event) (bool, error) {
	if event == nil {
		return false, fmt.Errorf("event is nil")
	}
	if previousEvent == nil {
		previousEvent = &vss.Event{}
	}
	vars := map[string]any{
		"source":             event.Source,
		"name":               event.Data.Name,
		"durationNs":         event.Data.DurationNs,
		"metadata":           event.Data.Metadata,
		"previousSource":     previousEvent.Source,
		"previousName":       previousEvent.Data.Name,
		"previousDurationNs": previousEvent.Data.DurationNs,
		"previousMetadata":   previousEvent.Data.Metadata,
	}

	out, _, err := prg.Eval(vars)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate CEL condition: %w", err)
	}
	return out.Type() == celtypes.BoolType && out.Value() == true, nil
}

func toFloat64(value any) float64 {
	switch v := value.(type) {
	case float64:
		return v
	case int:
		return float64(v)
	case int64:
		return float64(v)
	case int32:
		return float64(v)
	case int16:
		return float64(v)
	case int8:
		return float64(v)
	case float32:
		return float64(v)
	case uint64:
		return float64(v)
	case uint32:
		return float64(v)
	case uint16:
		return float64(v)
	case uint8:
		return float64(v)
	case uint:
		return float64(v)
	}
	return 0
}

func geoDistanceOpt() cel.EnvOption {
	return cel.Function("geoDistance",
		cel.Overload("geoDistance_double_double_double_double",
			[]*cel.Type{cel.DynType, cel.DynType, cel.DynType, cel.DynType},
			cel.DoubleType,
			cel.FunctionBinding(func(values ...ref.Val) ref.Val {
				coord1Lat := toFloat64(values[0].Value())
				coord1Lon := toFloat64(values[1].Value())
				coord2Lat := toFloat64(values[2].Value())
				coord2Lon := toFloat64(values[3].Value())

				coord1 := geodist.Coord{Lat: coord1Lat, Lon: coord1Lon}
				coord2 := geodist.Coord{Lat: coord2Lat, Lon: coord2Lon}
				_, km := geodist.HaversineDistance(coord1, coord2)
				return celtypes.Double(km)
			}),
		),
	)
}

func PrepareSignalCondition(celCondition string, valueType string) (cel.Program, error) {
	prg, _, err := compileSignalCondition(celCondition, valueType)
	return prg, err
}

func compileSignalCondition(celCondition string, valueType string) (cel.Program, *cel.Ast, error) {
	env, err := signalEnv()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build signal CEL env: %w", err)
	}
	ast, issues := env.Compile(celCondition)
	if issues != nil && issues.Err() != nil {
		return nil, nil, issues.Err()
	}
	prg, err := env.Program(ast,
		cel.CostLimit(CostLimit),
		cel.InterruptCheckFrequency(InterruptCheckFrequency),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to program CEL expression: %w", err)
	}
	vars := map[string]any{
		"valueNumber":         0,
		"valueString":         "",
		"source":              "",
		"previousValueNumber": 0,
		"previousValueString": "",
		"previousSource":      "",
	}

	switch valueType {
	case signals.NumberType:
		vars["value"] = 0
		vars["previousValue"] = 0
	case signals.StringType:
		vars["value"] = ""
		vars["previousValue"] = ""
	case signals.LocationType:
		vars["value.latitude"] = 0
		vars["value.longitude"] = 0
		vars["value.hdop"] = 0
		vars["previousValue.latitude"] = 0
		vars["previousValue.longitude"] = 0
		vars["previousValue.hdop"] = 0
	default:
		return nil, nil, fmt.Errorf("unknown value type: %s", valueType)
	}

	out, _, err := prg.Eval(vars)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to evaluate CEL condition: %w", err)
	}
	if out.Type() != celtypes.BoolType {
		return nil, nil, fmt.Errorf("output type is not bool: %s", out.Type())
	}
	return prg, ast, nil
}

func EvaluateSignalCondition(prg cel.Program, signal, previousSignal *vss.Signal, valueType string) (bool, error) {
	if signal == nil {
		return false, fmt.Errorf("signal is nil")
	}
	if previousSignal == nil {
		previousSignal = &vss.Signal{}
	}
	vars := map[string]any{
		"valueNumber":         signal.Data.ValueNumber,
		"valueString":         signal.Data.ValueString,
		"source":              signal.Source,
		"previousValueNumber": previousSignal.Data.ValueNumber,
		"previousValueString": previousSignal.Data.ValueString,
		"previousSource":      previousSignal.Source,
	}
	switch valueType {
	case signals.NumberType:
		vars["value"] = signal.Data.ValueNumber
		vars["previousValue"] = previousSignal.Data.ValueNumber
	case signals.StringType:
		vars["value"] = signal.Data.ValueString
		vars["previousValue"] = previousSignal.Data.ValueString
	case signals.LocationType:
		vars["value.latitude"] = signal.Data.ValueLocation.Latitude
		vars["value.longitude"] = signal.Data.ValueLocation.Longitude
		vars["value.hdop"] = signal.Data.ValueLocation.HDOP
		vars["previousValue.latitude"] = previousSignal.Data.ValueLocation.Latitude
		vars["previousValue.longitude"] = previousSignal.Data.ValueLocation.Longitude
		vars["previousValue.hdop"] = previousSignal.Data.ValueLocation.HDOP
	default:
		return false, fmt.Errorf("unknown value type: %s", valueType)
	}

	out, _, err := prg.Eval(vars)
	if err != nil {
		return false, fmt.Errorf("failed to evaluate CEL condition: %w", err)
	}
	return out.Type() == celtypes.BoolType && out.Value() == true, nil
}
