package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Event struct {
	SensorID   string    `json:"sensor_id"`
	Type       string    `json:"sensor_type"`
	Value      float64   `json:"value"`
	Timestamp  int64     `json:"timestamp"`
	Location   Location  `json:"location"`
	ReceivedAt time.Time `json:"-"`
}

type Location struct {
	Floor int    `json:"floor"`
	Room  string `json:"room"`
}

type AlertLevel string

const (
	INFO     AlertLevel = "INFO"
	WARNING  AlertLevel = "WARNING"
	CRITICAL AlertLevel = "CRITICAL"
)

type Alert struct {
	ID        string     `json:"id"`
	SensorID  string     `json:"sensor_id"`
	Level     AlertLevel `json:"level"`
	Message   string     `json:"message"`
	Timestamp time.Time  `json:"timestamp"`
	Location  Location   `json:"location"`
}

type SensorState struct {
	LastSeen     time.Time
	LastValue    float64
	FailureCount int
	RecentValues []TimestampedValue
	LastAlert    time.Time
}

type TimestampedValue struct {
	Value     float64
	Timestamp time.Time
}

type EventProcessor struct {
	sensorStates map[string]*SensorState
	alertChan    chan Alert
	eventChan    chan Event
	stateMutex   sync.RWMutex
	config       Config
	stats        ProcessingStats
	statsMutex   sync.RWMutex
}

type Config struct {
	TempChangeThreshold float64       `json:"temp_change_threshold"`
	TempChangeWindow    time.Duration `json:"temp_change_window"`
	TempRangeMin        float64       `json:"temp_range_min"`
	TempRangeMax        float64       `json:"temp_range_max"`
	TempRangeWindow     time.Duration `json:"temp_range_window"`
	MotionTimeout       time.Duration `json:"motion_timeout"`
	AlertRateLimit      time.Duration `json:"alert_rate_limit"`
	AirQualityThreshold float64       `json:"air_quality_threshold"`
	BusinessHoursStart  int           `json:"business_hours_start"`
	BusinessHoursEnd    int           `json:"business_hours_end"`
	MaxRecentValues     int           `json:"max_recent_values"`
	EventChannelBuffer  int           `json:"event_channel_buffer"`
	AlertChannelBuffer  int           `json:"alert_channel_buffer"`
}

type ProcessingStats struct {
	EventsProcessed   int64
	EventsPerSecond   float64
	AlertsGenerated   int64
	MalformedEvents   int64
	LastStatsUpdate   time.Time
	ProcessingLatency time.Duration
}

func NewEventProcessor(config Config) *EventProcessor {
	return &EventProcessor{
		sensorStates: make(map[string]*SensorState),
		alertChan:    make(chan Alert, config.AlertChannelBuffer),
		eventChan:    make(chan Event, config.EventChannelBuffer),
		config:       config,
		stats: ProcessingStats{
			LastStatsUpdate: time.Now(),
		},
	}
}

func (ep *EventProcessor) Start(ctx context.Context) {
	go ep.handleAlerts(ctx)
	go ep.reportStats(ctx)
	go ep.processEvents(ctx)
	go ep.monitorSensorHealth(ctx)
}

func (ep *EventProcessor) processEvents(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	var lastSecondCount int64

	for {
		select {
		case <-ctx.Done():
			return
		case event := <-ep.eventChan:
			startTime := time.Now()
			ep.processEvent(event)

			ep.statsMutex.Lock()
			ep.stats.EventsProcessed++
			ep.stats.ProcessingLatency = time.Since(startTime)
			ep.statsMutex.Unlock()

		case <-ticker.C:
			ep.statsMutex.Lock()
			currentCount := ep.stats.EventsProcessed
			ep.stats.EventsPerSecond = float64(currentCount - lastSecondCount)
			lastSecondCount = currentCount
			ep.statsMutex.Unlock()
		}
	}
}

func (ep *EventProcessor) processEvent(event Event) {
	ep.stateMutex.Lock()
	defer ep.stateMutex.Unlock()
	state, exists := ep.sensorStates[event.SensorID]
	if !exists {
		state = &SensorState{
			RecentValues: make([]TimestampedValue, 0, ep.config.MaxRecentValues),
		}
		ep.sensorStates[event.SensorID] = state
	}
	now := time.Now()
	state.LastSeen = now
	state.LastValue = event.Value
	state.RecentValues = append(state.RecentValues, TimestampedValue{
		Value:     event.Value,
		Timestamp: now,
	})
	cutoff := now.Add(-ep.config.TempChangeWindow)
	filtered := state.RecentValues[:0]
	for _, val := range state.RecentValues {
		if val.Timestamp.After(cutoff) {
			filtered = append(filtered, val)
		}
	}
	state.RecentValues = filtered
	ep.detectAnomalies(event, state)
}

func (ep *EventProcessor) detectAnomalies(event Event, state *SensorState) {
	now := time.Now()
	if now.Sub(state.LastAlert) < ep.config.AlertRateLimit {
		return
	}
	switch event.Type {
	case "temperature":
		ep.detectTemperatureAnomalies(event, state)
	case "motion":
		ep.detectMotionAnomalies(event, state)
	case "air_quality":
		ep.detectAirQualityAnomalies(event, state)
	}

	ep.checkCrossSensorCorrelation(event)
}

func (ep *EventProcessor) detectTemperatureAnomalies(event Event, state *SensorState) {
	if len(state.RecentValues) >= 2 {
		oldest := state.RecentValues[0]
		latest := state.RecentValues[len(state.RecentValues)-1]

		if latest.Timestamp.Sub(oldest.Timestamp) <= ep.config.TempChangeWindow {
			change := math.Abs(latest.Value - oldest.Value)
			if change > ep.config.TempChangeThreshold {
				ep.generateAlert(event, WARNING, fmt.Sprintf(
					"Rapid temperature change: %.1f°C in %v",
					change, latest.Timestamp.Sub(oldest.Timestamp).Round(time.Second),
				))
				state.LastAlert = time.Now()
				return
			}
		}
	}

	if event.Value < ep.config.TempRangeMin || event.Value > ep.config.TempRangeMax {
		outOfRangeStart := time.Now()
		for i := len(state.RecentValues) - 1; i >= 0; i-- {
			val := state.RecentValues[i]
			if val.Value >= ep.config.TempRangeMin && val.Value <= ep.config.TempRangeMax {
				break
			}
			outOfRangeStart = val.Timestamp
		}

		if time.Since(outOfRangeStart) > ep.config.TempRangeWindow {
			level := WARNING
			if event.Value < 10 || event.Value > 35 {
				level = CRITICAL
			}

			ep.generateAlert(event, level, fmt.Sprintf(
				"Temperature out of range: %.1f°C for %v",
				event.Value, time.Since(outOfRangeStart).Round(time.Minute),
			))
			state.LastAlert = time.Now()
		}
	}
}

func (ep *EventProcessor) detectMotionAnomalies(event Event, state *SensorState) {
	now := time.Now()
	hour := now.Hour()
	weekday := now.Weekday()
	if event.Value == 0 && hour >= ep.config.BusinessHoursStart && hour < ep.config.BusinessHoursEnd {
		if time.Since(state.LastSeen) > ep.config.MotionTimeout {
			ep.generateAlert(event, WARNING, fmt.Sprintf(
				"No motion detected for %v during business hours",
				time.Since(state.LastSeen).Round(time.Minute),
			))
			state.LastAlert = now
		}
	}

	if event.Value > 0 && hour >= 22 && weekday >= time.Monday && weekday <= time.Friday {
		ep.generateAlert(event, INFO, "Motion detected after hours on weekday")
		state.LastAlert = now
	}
}

func (ep *EventProcessor) detectAirQualityAnomalies(event Event, state *SensorState) {
	if event.Value < ep.config.AirQualityThreshold {
		ep.generateAlert(event, WARNING, fmt.Sprintf(
			"Poor air quality: %.1f",
			event.Value,
		))
		state.LastAlert = time.Now()
	}
}

func (ep *EventProcessor) checkCrossSensorCorrelation(event Event) {
	if event.Type != "air_quality" || event.Value >= ep.config.AirQualityThreshold {
		return
	}
	for sensorID, state := range ep.sensorStates {
		if sensorID == event.SensorID {
			continue
		}
		if len(state.RecentValues) > 0 {
			recent := state.RecentValues[len(state.RecentValues)-1]
			if recent.Value > 0 && time.Since(recent.Timestamp) < time.Minute*5 {
				ep.generateAlert(event, CRITICAL,
					"Poor air quality with detected motion - possible emergency")
				return
			}
		}
	}
}

func (ep *EventProcessor) generateAlert(event Event, level AlertLevel, message string) {
	alert := Alert{
		ID:        fmt.Sprintf("%s_%d", event.SensorID, time.Now().UnixNano()),
		SensorID:  event.SensorID,
		Level:     level,
		Message:   message,
		Timestamp: time.Now(),
		Location:  event.Location,
	}

	select {
	case ep.alertChan <- alert:
		ep.statsMutex.Lock()
		ep.stats.AlertsGenerated++
		ep.statsMutex.Unlock()
	default:
		log.Printf("Alert channel full, dropping alert: %s", alert.Message)
	}
}

func (ep *EventProcessor) handleAlerts(ctx context.Context) {
	alertGroups := make(map[string][]Alert)
	ticker := time.NewTicker(time.Second * 30) // aggre alerts every 30 seconds
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case alert := <-ep.alertChan:
			locationKey := fmt.Sprintf("floor_%d_%s", alert.Location.Floor, alert.Location.Room)
			alertGroups[locationKey] = append(alertGroups[locationKey], alert)

			if alert.Level == CRITICAL {
				ep.processAlert(alert)
			}

		case <-ticker.C:
			for location, alerts := range alertGroups {
				if len(alerts) > 1 {
					ep.processGroupedAlerts(location, alerts)
				} else if len(alerts) == 1 {
					ep.processAlert(alerts[0])
				}
			}
			for k := range alertGroups {
				delete(alertGroups, k)
			}
		}
	}
}

func (ep *EventProcessor) processAlert(alert Alert) {
	log.Printf("[%s] %s: %s (Location: Floor %d, %s)",
		alert.Level, alert.SensorID, alert.Message,
		alert.Location.Floor, alert.Location.Room)
}

func (ep *EventProcessor) processGroupedAlerts(location string, alerts []Alert) {
	levelCounts := make(map[AlertLevel]int)
	for _, alert := range alerts {
		levelCounts[alert.Level]++
	}

	log.Printf("[GROUPED] Location %s: %d alerts (%d CRITICAL, %d WARNING, %d INFO)",
		location, len(alerts),
		levelCounts[CRITICAL], levelCounts[WARNING], levelCounts[INFO])
}

func (ep *EventProcessor) monitorSensorHealth(ctx context.Context) {
	ticker := time.NewTicker(time.Minute * 5)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ep.checkSensorHealth(ctx)
		}
	}
}

func (ep *EventProcessor) checkSensorHealth(ctx context.Context) {
	ep.stateMutex.RLock()
	defer ep.stateMutex.RUnlock()

	now := time.Now()
	for sensorID, state := range ep.sensorStates {
		if now.Sub(state.LastSeen) > time.Minute*10 {
			log.Printf("Sensor %s appears offline (last seen: %v ago)",
				sensorID, now.Sub(state.LastSeen).Round(time.Second))
		}
	}
}

func (ep *EventProcessor) reportStats(ctx context.Context) {
	ticker := time.NewTicker(time.Second * 10)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ep.printStats()
		}
	}
}

func (ep *EventProcessor) printStats() {
	ep.statsMutex.RLock()
	stats := ep.stats
	ep.statsMutex.RUnlock()

	log.Printf("Stats: %d events processed, %.0f events/sec, %d alerts, %.2fms avg latency",
		stats.EventsProcessed, stats.EventsPerSecond, stats.AlertsGenerated,
		float64(stats.ProcessingLatency.Nanoseconds())/1e6)
}

func (ep *EventProcessor) IngestEvent(event Event) error {
	event.ReceivedAt = time.Now()
	select {
	case ep.eventChan <- event:
		return nil
	default:
		return fmt.Errorf("event channel full")
	}
}

func (ep *EventProcessor) GetStats() ProcessingStats {
	ep.statsMutex.RLock()
	defer ep.statsMutex.RUnlock()
	return ep.stats
}

type DataGenerator struct {
	sensorIDs []string
	config    Config
}

func NewDataGenerator() *DataGenerator {
	sensorIDs := []string{
		"temp_01_floor_1", "temp_02_floor_1", "temp_01_floor_2",
		"humidity_01_floor_1", "humidity_02_floor_2",
		"motion_01_floor_1", "motion_02_floor_1", "motion_01_floor_2",
		"air_quality_01_floor_1", "air_quality_01_floor_2",
		"noise_01_floor_1", "noise_01_floor_2",
	}

	return &DataGenerator{
		sensorIDs: sensorIDs,
	}
}

func (dg *DataGenerator) GenerateEvent() Event {
	sensorID := dg.sensorIDs[rand.Intn(len(dg.sensorIDs))]
	sensorType := dg.getSensorType(sensorID)

	event := Event{
		SensorID:  sensorID,
		Type:      sensorType,
		Timestamp: time.Now().UnixMilli(),
		Location:  dg.getLocation(sensorID),
	}

	event.Value = dg.generateValue(sensorType)
	return event
}

func (dg *DataGenerator) getSensorType(sensorID string) string {
	if len(sensorID) > 4 {
		switch sensorID[:4] {
		case "temp":
			return "temperature"
		case "humi":
			return "humidity"
		case "moti":
			return "motion"
		case "air_":
			return "air_quality"
		case "nois":
			return "noise_level"
		}
	}
	return "unknown"
}

func (dg *DataGenerator) getLocation(sensorID string) Location {
	floor := 1
	if len(sensorID) > 10 && sensorID[len(sensorID)-1] == '2' {
		floor = 2
	}

	rooms := []string{"conference_a", "office_101", "lobby", "kitchen"}
	return Location{
		Floor: floor,
		Room:  rooms[rand.Intn(len(rooms))],
	}
}

func (dg *DataGenerator) generateValue(sensorType string) float64 {
	switch sensorType {
	case "temperature":
		if rand.Float64() < 0.05 {
			if rand.Float64() < 0.5 {
				return 15.0 + rand.Float64()*5.0
			} else {
				return 28.0 + rand.Float64()*10.0
			}
		}
		return 20.0 + rand.Float64()*4.0 + rand.NormFloat64()*0.5

	case "humidity":
		return 40.0 + rand.Float64()*20.0 + rand.NormFloat64()*2.0

	case "motion":
		hour := time.Now().Hour()
		if hour >= 9 && hour <= 17 {
			return float64(rand.Intn(2))
		} else {
			if rand.Float64() < 0.1 {
				return 1.0
			}
			return 0.0
		}

	case "air_quality":
		if rand.Float64() < 0.03 { // 3% chance of poor air quality
			return 20.0 + rand.Float64()*20.0
		}
		return 60.0 + rand.Float64()*20.0 + rand.NormFloat64()*3.0

	case "noise_level":
		return 35.0 + rand.Float64()*30.0 + rand.NormFloat64()*2.0

	default:
		return rand.Float64() * 100
	}
}

func (dg *DataGenerator) GenerateToFile(filename string, count int) error {
	file, err := os.Create(filename)
	if err != nil {
		return err
	}
	defer file.Close()

	for i := 0; i < count; i++ {
		event := dg.GenerateEvent()
		data, err := json.Marshal(event)
		if err != nil {
			return err
		}

		if _, err := file.WriteString(string(data) + "\n"); err != nil {
			return err
		}

		if rand.Float64() < 0.001 {
			file.WriteString(`{"invalid": "json",` + "\n")
		}
	}

	return nil
}

func getDefaultConfig() Config {
	return Config{
		TempChangeThreshold: 5.0,
		TempChangeWindow:    time.Minute * 2,
		TempRangeMin:        18.0,
		TempRangeMax:        26.0,
		TempRangeWindow:     time.Minute * 10,
		MotionTimeout:       time.Minute * 30,
		AlertRateLimit:      time.Minute * 5,
		AirQualityThreshold: 50.0,
		BusinessHoursStart:  9,
		BusinessHoursEnd:    17,
		MaxRecentValues:     100,
		EventChannelBuffer:  10000,
		AlertChannelBuffer:  1000,
	}
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("Usage: go run main.go [generate|process] [filename]")
		return
	}

	command := os.Args[1]

	switch command {
	case "generate":
		if len(os.Args) < 4 {
			fmt.Println("Usage: go run main.go generate <filename> <count>")
			return
		}

		filename := os.Args[2]
		var count int
		fmt.Sscanf(os.Args[3], "%d", &count)

		generator := NewDataGenerator()
		if err := generator.GenerateToFile(filename, count); err != nil {
			log.Fatal("Failed to generate data:", err)
		}
		fmt.Printf("Generated %d events to %s\n", count, filename)

	case "process":
		filename := "events.json"
		if len(os.Args) >= 3 {
			filename = os.Args[2]
		}

		config := getDefaultConfig()
		processor := NewEventProcessor(config)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		sigChan := make(chan os.Signal, 1)
		signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

		go func() {
			<-sigChan
			log.Println("Shutting down...")
			cancel()
		}()

		processor.Start(ctx)

		go func() {
			if _, err := os.Stat(filename); os.IsNotExist(err) {
				log.Println("Generating live data...")
				generator := NewDataGenerator()
				ticker := time.NewTicker(time.Millisecond)
				defer ticker.Stop()

				for {
					select {
					case <-ctx.Done():
						return
					case <-ticker.C:
						event := generator.GenerateEvent()
						if err := processor.IngestEvent(event); err != nil {
							log.Printf("Failed to ingest event: %v", err)
						}
					}
				}
			} else {
				// Process from file
				log.Printf("Processing events from %s...", filename)
				file, err := os.Open(filename)
				if err != nil {
					log.Fatal("Failed to open file:", err)
				}
				defer file.Close()

				scanner := bufio.NewScanner(file)
				for scanner.Scan() {
					var event Event
					if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
						processor.statsMutex.Lock()
						processor.stats.MalformedEvents++
						processor.statsMutex.Unlock()
						continue
					}

					if err := processor.IngestEvent(event); err != nil {
						log.Printf("Failed to ingest event: %v", err)
					}

					time.Sleep(time.Microsecond * 100)
				}

				if err := scanner.Err(); err != nil {
					log.Printf("Error reading file: %v", err)
				}
			}
		}()

		<-ctx.Done()

		stats := processor.GetStats()
		fmt.Printf("\nFinal Stats:\n")
		fmt.Printf("Events Processed: %d\n", stats.EventsProcessed)
		fmt.Printf("Alerts Generated: %d\n", stats.AlertsGenerated)
		fmt.Printf("Malformed Events: %d\n", stats.MalformedEvents)
		fmt.Printf("Average Processing Latency: %.2fms\n", float64(stats.ProcessingLatency.Nanoseconds())/1e6)

	default:
		fmt.Println("Unknown command. Use 'generate' or 'process'")
	}
}
