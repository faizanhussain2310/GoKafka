package api

// Kafka API keys
const (
	Produce         int16 = 0
	Fetch           int16 = 1
	ListOffsets     int16 = 2
	Metadata        int16 = 3
	LeaderAndIsr    int16 = 4
	StopReplica     int16 = 5
	UpdateMetadata  int16 = 6
	ControlledShutdown int16 = 7
	OffsetCommit    int16 = 8
	OffsetFetch     int16 = 9
	FindCoordinator int16 = 10
	JoinGroup       int16 = 11
	Heartbeat       int16 = 12
	LeaveGroup      int16 = 13
	SyncGroup       int16 = 14
	DescribeGroups  int16 = 15
	ListGroups      int16 = 16
	SaslHandshake   int16 = 17
	ApiVersions     int16 = 18
	CreateTopics    int16 = 19
	DeleteTopics    int16 = 20
)

// API version ranges supported by this broker
var SupportedVersions = map[int16][2]int16{
	ApiVersions:     {0, 3},
	Metadata:        {0, 9},
	Produce:         {0, 8},
	Fetch:           {0, 11},
	ListOffsets:     {0, 5},
	OffsetCommit:    {0, 8},
	OffsetFetch:     {0, 7},
	FindCoordinator: {0, 3},
	JoinGroup:       {0, 7},
	Heartbeat:       {0, 4},
	LeaveGroup:      {0, 4},
	SyncGroup:       {0, 5},
	CreateTopics:    {0, 5},
	DeleteTopics:    {0, 4},
}

// ErrorCode represents a Kafka error code
type ErrorCode int16

const (
	None                                ErrorCode = 0
	OffsetOutOfRange                    ErrorCode = 1
	CorruptMessage                      ErrorCode = 2
	UnknownTopicOrPartition             ErrorCode = 3
	InvalidFetchSize                    ErrorCode = 4
	LeaderNotAvailable                  ErrorCode = 5
	NotLeaderForPartition               ErrorCode = 6
	RequestTimedOut                     ErrorCode = 7
	BrokerNotAvailable                  ErrorCode = 8
	ReplicaNotAvailable                 ErrorCode = 9
	MessageTooLarge                     ErrorCode = 10
	StaleControllerEpoch                ErrorCode = 11
	OffsetMetadataTooLarge              ErrorCode = 12
	NetworkException                    ErrorCode = 13
	CoordinatorLoadInProgress           ErrorCode = 14
	CoordinatorNotAvailable             ErrorCode = 15
	NotCoordinator                      ErrorCode = 16
	InvalidTopicException               ErrorCode = 17
	RecordListTooLarge                  ErrorCode = 18
	NotEnoughReplicas                   ErrorCode = 19
	NotEnoughReplicasAfterAppend        ErrorCode = 20
	InvalidRequiredAcks                 ErrorCode = 21
	IllegalGeneration                   ErrorCode = 22
	InconsistentGroupProtocol           ErrorCode = 23
	InvalidGroupId                      ErrorCode = 24
	UnknownMemberId                     ErrorCode = 25
	InvalidSessionTimeout               ErrorCode = 26
	RebalanceInProgress                 ErrorCode = 27
	InvalidCommitOffsetSize             ErrorCode = 28
	TopicAuthorizationFailed            ErrorCode = 29
	GroupAuthorizationFailed            ErrorCode = 30
	ClusterAuthorizationFailed          ErrorCode = 31
	InvalidTimestamp                    ErrorCode = 32
	UnsupportedSaslMechanism            ErrorCode = 33
	IllegalSaslState                    ErrorCode = 34
	UnsupportedVersion                  ErrorCode = 35
	TopicAlreadyExists                  ErrorCode = 36
	InvalidPartitions                   ErrorCode = 37
	InvalidReplicationFactor            ErrorCode = 38
	InvalidReplicaAssignment            ErrorCode = 39
	InvalidConfig                       ErrorCode = 40
	NotController                       ErrorCode = 41
	InvalidRequest                      ErrorCode = 42
	UnsupportedForMessageFormat         ErrorCode = 43
	PolicyViolation                     ErrorCode = 44
	OutOfOrderSequenceNumber            ErrorCode = 45
	DuplicateSequenceNumber             ErrorCode = 46
	InvalidProducerEpoch                ErrorCode = 47
	InvalidTxnState                     ErrorCode = 48
	InvalidProducerIdMapping            ErrorCode = 49
	InvalidTransactionTimeout           ErrorCode = 50
	ConcurrentTransactions              ErrorCode = 51
	TransactionCoordinatorFenced        ErrorCode = 52
	TransactionalIdAuthorizationFailed  ErrorCode = 53
	SecurityDisabled                    ErrorCode = 54
	OperationNotAttempted               ErrorCode = 55
	KafkaStorageError                   ErrorCode = 56
	LogDirNotFound                      ErrorCode = 57
	SaslAuthenticationFailed            ErrorCode = 58
	UnknownProducerId                   ErrorCode = 59
	ReassignmentInProgress              ErrorCode = 60
	DelegationTokenAuthDisabled         ErrorCode = 61
	DelegationTokenNotFound             ErrorCode = 62
	DelegationTokenOwnerMismatch        ErrorCode = 63
	DelegationTokenRequestNotAllowed    ErrorCode = 64
	DelegationTokenAuthorizationFailed  ErrorCode = 65
	DelegationTokenExpired              ErrorCode = 66
	InvalidPrincipalType                ErrorCode = 67
	NonEmptyGroup                       ErrorCode = 68
	GroupIdNotFound                     ErrorCode = 69
	FetchSessionIdNotFound              ErrorCode = 70
	InvalidFetchSessionEpoch            ErrorCode = 71
	ListenerNotFound                    ErrorCode = 72
	TopicDeletionDisabled               ErrorCode = 73
	FencedLeaderEpoch                   ErrorCode = 74
	UnknownLeaderEpoch                  ErrorCode = 75
	UnsupportedCompressionType          ErrorCode = 76
	StaleBrokerEpoch                    ErrorCode = 77
	OffsetNotAvailable                  ErrorCode = 78
	MemberIdRequired                    ErrorCode = 79
	PreferredLeaderNotAvailable         ErrorCode = 80
	GroupMaxSizeReached                 ErrorCode = 81
	FencedInstanceId                    ErrorCode = 82
)
