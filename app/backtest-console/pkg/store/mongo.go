package store

import (
	"context"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"backtest-console/pkg/model"
)

// MongoStore provides MongoDB-backed persistence for tasks, results, and data metadata.
type MongoStore struct {
	client   *mongo.Client
	db       *mongo.Database
	tasks    *mongo.Collection
	results  *mongo.Collection
	dataMeta *mongo.Collection
}

// NewMongoStore connects to MongoDB at the given URI, selects the named database,
// initialises collections, and creates required indexes.
func NewMongoStore(uri, database string) (*MongoStore, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("mongo connect: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err = client.Ping(ctx, nil); err != nil {
		return nil, fmt.Errorf("mongo ping: %w", err)
	}

	db := client.Database(database)
	s := &MongoStore{
		client:   client,
		db:       db,
		tasks:    db.Collection("tasks"),
		results:  db.Collection("results"),
		dataMeta: db.Collection("data_meta"),
	}

	if err = s.ensureIndexes(ctx); err != nil {
		return nil, fmt.Errorf("mongo ensure indexes: %w", err)
	}

	return s, nil
}

// ensureIndexes creates secondary indexes that speed up common queries.
func (s *MongoStore) ensureIndexes(ctx context.Context) error {
	taskIndexes := []mongo.IndexModel{
		{
			Keys: bson.D{{Key: "status", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "batch_id", Value: 1}},
		},
		{
			Keys: bson.D{{Key: "created_at", Value: -1}},
		},
	}
	if _, err := s.tasks.Indexes().CreateMany(ctx, taskIndexes); err != nil {
		return fmt.Errorf("create task indexes: %w", err)
	}

	resultIndexes := []mongo.IndexModel{
		{
			Keys:    bson.D{{Key: "task_id", Value: 1}},
			Options: options.Index().SetUnique(true),
		},
	}
	if _, err := s.results.Indexes().CreateMany(ctx, resultIndexes); err != nil {
		return fmt.Errorf("create result indexes: %w", err)
	}

	return nil
}

// ---------------------------------------------------------------------------
// Task Operations
// ---------------------------------------------------------------------------

// CreateTask inserts a new task document.
func (s *MongoStore) CreateTask(ctx context.Context, task *model.Task) error {
	_, err := s.tasks.InsertOne(ctx, task)
	if err != nil {
		return fmt.Errorf("insert task: %w", err)
	}
	return nil
}

// GetTask retrieves a single task by its ID.
func (s *MongoStore) GetTask(ctx context.Context, id string) (*model.Task, error) {
	var task model.Task
	err := s.tasks.FindOne(ctx, bson.M{"_id": id}).Decode(&task)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, fmt.Errorf("find task %s: %w", id, err)
	}
	return &task, nil
}

// TaskFilter controls which tasks are returned by ListTasks.
type TaskFilter struct {
	Status   string
	BatchID  string
	Page     int
	PageSize int
}

// ListTasks queries tasks matching the filter, returns the page of results and the total count.
func (s *MongoStore) ListTasks(ctx context.Context, filter TaskFilter) ([]*model.Task, int64, error) {
	query := bson.M{}
	if filter.Status != "" {
		query["status"] = filter.Status
	}
	if filter.BatchID != "" {
		query["batch_id"] = filter.BatchID
	}

	total, err := s.tasks.CountDocuments(ctx, query)
	if err != nil {
		return nil, 0, fmt.Errorf("count tasks: %w", err)
	}

	page := filter.Page
	if page < 1 {
		page = 1
	}
	pageSize := filter.PageSize
	if pageSize < 1 {
		pageSize = 20
	}
	skip := int64((page - 1) * pageSize)

	findOpts := options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}}).
		SetSkip(skip).
		SetLimit(int64(pageSize))

	cursor, err := s.tasks.Find(ctx, query, findOpts)
	if err != nil {
		return nil, 0, fmt.Errorf("find tasks: %w", err)
	}
	defer cursor.Close(ctx)

	var tasks []*model.Task
	if err = cursor.All(ctx, &tasks); err != nil {
		return nil, 0, fmt.Errorf("decode tasks: %w", err)
	}

	return tasks, total, nil
}

// UpdateTaskStatus sets the status and updated_at timestamp of a task.
func (s *MongoStore) UpdateTaskStatus(ctx context.Context, id, status string) error {
	res, err := s.tasks.UpdateOne(ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"status":     status,
			"updated_at": time.Now(),
		}},
	)
	if err != nil {
		return fmt.Errorf("update task status: %w", err)
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("task %s not found", id)
	}
	return nil
}

// UpdateTaskProgress sets the progress sub-document and updated_at timestamp.
func (s *MongoStore) UpdateTaskProgress(ctx context.Context, id string, progress model.TaskProgress) error {
	res, err := s.tasks.UpdateOne(ctx,
		bson.M{"_id": id},
		bson.M{"$set": bson.M{
			"progress":   progress,
			"updated_at": time.Now(),
		}},
	)
	if err != nil {
		return fmt.Errorf("update task progress: %w", err)
	}
	if res.MatchedCount == 0 {
		return fmt.Errorf("task %s not found", id)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Result Operations
// ---------------------------------------------------------------------------

// SaveResult upserts a backtest result keyed by task_id.
func (s *MongoStore) SaveResult(ctx context.Context, result *model.BacktestResult) error {
	opts := options.Replace().SetUpsert(true)
	_, err := s.results.ReplaceOne(ctx,
		bson.M{"task_id": result.TaskID},
		result,
		opts,
	)
	if err != nil {
		return fmt.Errorf("save result: %w", err)
	}
	return nil
}

// GetResult retrieves the backtest result associated with a given task ID.
func (s *MongoStore) GetResult(ctx context.Context, taskID string) (*model.BacktestResult, error) {
	var result model.BacktestResult
	err := s.results.FindOne(ctx, bson.M{"task_id": taskID}).Decode(&result)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, fmt.Errorf("find result for task %s: %w", taskID, err)
	}
	return &result, nil
}

// ---------------------------------------------------------------------------
// Data Meta Operations
// ---------------------------------------------------------------------------

// UpsertDataMeta inserts or replaces a data-meta document keyed by Symbol (_id).
func (s *MongoStore) UpsertDataMeta(ctx context.Context, meta *model.DataMeta) error {
	meta.UpdatedAt = time.Now()
	opts := options.Replace().SetUpsert(true)
	_, err := s.dataMeta.ReplaceOne(ctx,
		bson.M{"_id": meta.Symbol},
		meta,
		opts,
	)
	if err != nil {
		return fmt.Errorf("upsert data meta: %w", err)
	}
	return nil
}

// ListDataMeta returns all data-meta documents.
func (s *MongoStore) ListDataMeta(ctx context.Context) ([]*model.DataMeta, error) {
	cursor, err := s.dataMeta.Find(ctx, bson.M{})
	if err != nil {
		return nil, fmt.Errorf("find data meta: %w", err)
	}
	defer cursor.Close(ctx)

	var metas []*model.DataMeta
	if err = cursor.All(ctx, &metas); err != nil {
		return nil, fmt.Errorf("decode data meta: %w", err)
	}
	return metas, nil
}

// GetDataMeta retrieves a single data-meta document by symbol.
func (s *MongoStore) GetDataMeta(ctx context.Context, symbol string) (*model.DataMeta, error) {
	var meta model.DataMeta
	err := s.dataMeta.FindOne(ctx, bson.M{"_id": symbol}).Decode(&meta)
	if err != nil {
		if err == mongo.ErrNoDocuments {
			return nil, nil
		}
		return nil, fmt.Errorf("find data meta %s: %w", symbol, err)
	}
	return &meta, nil
}

// DeleteDataMeta removes a data-meta document by symbol.
func (s *MongoStore) DeleteDataMeta(ctx context.Context, symbol string) error {
	res, err := s.dataMeta.DeleteOne(ctx, bson.M{"_id": symbol})
	if err != nil {
		return fmt.Errorf("delete data meta: %w", err)
	}
	if res.DeletedCount == 0 {
		return fmt.Errorf("data meta %s not found", symbol)
	}
	return nil
}

// ---------------------------------------------------------------------------
// Dashboard Aggregation
// ---------------------------------------------------------------------------

// TaskStats summarises task counts, success rate, and average duration.
type TaskStats struct {
	Total       int64   `json:"total"`
	Pending     int64   `json:"pending"`
	Running     int64   `json:"running"`
	Success     int64   `json:"success"`
	Failed      int64   `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	AvgDuration float64 `json:"avg_duration_ms"`
	TodayNew    int64   `json:"today_new"`
}

// GetTaskStats runs an aggregation pipeline that counts tasks by status,
// computes the success rate, and averages the duration of completed tasks.
func (s *MongoStore) GetTaskStats(ctx context.Context) (*TaskStats, error) {
	// Count by status using a single aggregation.
	pipeline := bson.A{
		bson.M{"$group": bson.M{
			"_id":   "$status",
			"count": bson.M{"$sum": 1},
		}},
	}

	cursor, err := s.tasks.Aggregate(ctx, pipeline)
	if err != nil {
		return nil, fmt.Errorf("aggregate task stats: %w", err)
	}
	defer cursor.Close(ctx)

	type statusCount struct {
		ID    string `bson:"_id"`
		Count int64  `bson:"count"`
	}

	stats := &TaskStats{}
	for cursor.Next(ctx) {
		var sc statusCount
		if err = cursor.Decode(&sc); err != nil {
			return nil, fmt.Errorf("decode status count: %w", err)
		}
		switch sc.ID {
		case model.TaskStatusPending:
			stats.Pending = sc.Count
		case model.TaskStatusRunning:
			stats.Running = sc.Count
		case model.TaskStatusSuccess:
			stats.Success = sc.Count
		case model.TaskStatusFailed:
			stats.Failed = sc.Count
		}
		stats.Total += sc.Count
	}

	if stats.Success+stats.Failed > 0 {
		stats.SuccessRate = float64(stats.Success) / float64(stats.Success+stats.Failed)
	}

	// Average duration of completed (SUCCESS) tasks from results collection.
	durationPipeline := bson.A{
		bson.M{"$match": bson.M{"duration": bson.M{"$gt": 0}}},
		bson.M{"$group": bson.M{
			"_id":          nil,
			"avg_duration": bson.M{"$avg": "$duration"},
		}},
	}

	dCursor, err := s.results.Aggregate(ctx, durationPipeline)
	if err != nil {
		return nil, fmt.Errorf("aggregate avg duration: %w", err)
	}
	defer dCursor.Close(ctx)

	if dCursor.Next(ctx) {
		var doc struct {
			AvgDuration float64 `bson:"avg_duration"`
		}
		if err = dCursor.Decode(&doc); err == nil {
			stats.AvgDuration = doc.AvgDuration
		}
	}

	// Count tasks created today.
	now := time.Now()
	startOfDay := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	todayCount, err := s.tasks.CountDocuments(ctx, bson.M{
		"created_at": bson.M{"$gte": startOfDay},
	})
	if err != nil {
		return nil, fmt.Errorf("count today tasks: %w", err)
	}
	stats.TodayNew = todayCount

	return stats, nil
}

// GetRecentTasks returns the most recently created tasks up to the given limit.
func (s *MongoStore) GetRecentTasks(ctx context.Context, limit int) ([]*model.Task, error) {
	if limit <= 0 {
		limit = 10
	}
	findOpts := options.Find().
		SetSort(bson.D{{Key: "created_at", Value: -1}}).
		SetLimit(int64(limit))

	cursor, err := s.tasks.Find(ctx, bson.M{}, findOpts)
	if err != nil {
		return nil, fmt.Errorf("find recent tasks: %w", err)
	}
	defer cursor.Close(ctx)

	var tasks []*model.Task
	if err = cursor.All(ctx, &tasks); err != nil {
		return nil, fmt.Errorf("decode recent tasks: %w", err)
	}
	return tasks, nil
}

// Close disconnects the MongoDB client.
func (s *MongoStore) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}
