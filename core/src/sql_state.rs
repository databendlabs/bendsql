// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! SQLSTATE values for errors that carry none.
//!
//! Servers since databendlabs/databend#21349 send `sql_state` with each
//! error. For older servers, [`server_sql_state`] maps the Databend error
//! code with the same table, copied from
//! `src/common/exception/src/exception_code.rs` at databendlabs/databend
//! 1c7feb4c3f. Errors of the Databend Cloud gateway carry a `kind` instead
//! of a code; [`gateway_sql_state`] maps it. Errors raised by the client
//! itself use the constants below.

/// Internal error: the default for an unknown error code.
pub const INTERNAL_ERROR: &str = "XX000";
/// A connection to the server could not be established: the request did not
/// run and can be retried safely. A server or gateway must send it only when
/// the request did not run; see [`crate::Error::is_connect_failed`].
pub const CONNECTION_NOT_ESTABLISHED: &str = "08001";
/// The request may have reached the server, but its outcome is unknown.
pub const OUTCOME_UNKNOWN: &str = "08007";
/// The server sent data the client cannot understand.
pub const PROTOCOL_VIOLATION: &str = "08P01";
/// The caller passed an invalid argument, such as a malformed DSN.
pub const INVALID_PARAMETER_VALUE: &str = "22023";
/// A value cannot be converted into the requested type.
pub const DATA_EXCEPTION: &str = "22000";
/// A local file or network read or write failed.
pub const IO_ERROR: &str = "58030";
/// The server rejected the credentials.
pub const INVALID_AUTHORIZATION: &str = "28000";
/// An HTTP error without a Databend error, such as one from a proxy.
pub const SYSTEM_ERROR: &str = "58000";
/// The query is no longer available on the server.
pub const OBJECT_NOT_IN_PREREQUISITE_STATE: &str = "55000";

/// SQLSTATE of a Databend error code, for servers that do not send one.
pub fn server_sql_state(code: u16) -> &'static str {
    find_server_sql_state(code).unwrap_or(INTERNAL_ERROR)
}

/// Five uppercase ASCII letters or digits, as SQL defines a SQLSTATE.
pub fn is_valid(state: &str) -> bool {
    state.len() == 5
        && state
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

pub(crate) fn find_server_sql_state(code: u16) -> Option<&'static str> {
    SERVER_SQL_STATES
        .binary_search_by_key(&code, |&(code, _)| code)
        .ok()
        .map(|i| SERVER_SQL_STATES[i].1)
}

/// Gateway error kinds raised before the request is forwarded to a
/// warehouse: the request did not run.
pub(crate) const GATEWAY_NOT_FORWARDED: &[&str] = &[
    "HealthCheckFailed",
    "NoAvailableInstance",
    "ProvisionWarehouseTimeout",
];

/// SQLSTATE of a Databend Cloud gateway error `kind`, from `gateway/errors`
/// of the cloud platform. `None` for an unknown kind.
pub fn gateway_sql_state(kind: &str) -> Option<&'static str> {
    Some(match kind {
        kind if GATEWAY_NOT_FORWARDED.contains(&kind) => CONNECTION_NOT_ESTABLISHED,
        // Forwarded, but the warehouse connection broke before a response.
        "RequestInterrupted" => OUTCOME_UNKNOWN,
        "AuthorizationRequired" | "AuthorizationFailed" => INVALID_AUTHORIZATION,
        "ForbiddenAccessUser" | "WarehouseAccessDenied" => "42501",
        "BadTenant" | "TenantNotFound" => "08004",
        "TenantFeatureNotEnabled" | "AdvancedOptionsNotAllowed" => "0A000",
        "WarehouseNotFound" | "TableConfigNotFound" => "42704",
        "TableConfigAlreadyExists" => "42710",
        "WarehouseResumeRequired" => OBJECT_NOT_IN_PREREQUISITE_STATE,
        "WarehouseLimitExceeded" => "54000",
        "ClientCanceled" => "57014",
        "BadWarehouse"
        | "BadRequest"
        | "TenantHeaderRequired"
        | "WarehouseHeaderRequired"
        | "DatabaseHeaderRequired"
        | "TableHeaderRequired"
        | "IllegalHostName"
        | "AutoSuspendTooShort"
        | "InvalidWarehouseName"
        | "InvalidInternalWarehouseName"
        | "InvalidAutoSuspendInterval"
        | "InvalidAutoScaleClusters"
        | "InvalidQueryEnvOverrides"
        | "TooManyTags"
        | "EmptyTagName"
        | "TagNameTooLong"
        | "TagValueTooLong" => INVALID_PARAMETER_VALUE,
        "Unexpected" | "InternalError" => INTERNAL_ERROR,
        _ => return None,
    })
}

/// Sorted by code.
#[rustfmt::skip]
const SERVER_SQL_STATES: &[(u16, &str)] = &[
    (0, "00000"), // Ok
    (1001, "XX000"), // Internal
    (1002, "42000"), // Unimplemented
    (1003, "3D000"), // UnknownDatabase
    (1004, "3D000"), // UnknownDatabaseId
    (1005, "42601"), // SyntaxException
    (1006, "22000"), // BadArguments
    (1007, "22000"), // IllegalDataType
    (1008, "42883"), // UnknownFunction
    (1010, "22000"), // BadDataValueType
    (1016, "22000"), // EmptyData
    (1017, "22000"), // DataStructMissMatch
    (1018, "22000"), // BadDataArrayLength
    (1020, "42P01"), // UnknownTableId
    (1025, "42P01"), // UnknownTable
    (1026, "42P01"), // UnknownView
    (1027, "42883"), // UnknownAggregateFunction
    (1028, "42000"), // NumberArgumentsNotMatch
    (1029, "42000"), // ViewDependencyError
    (1030, "XX000"), // EmptyDataFromServer
    (1035, "58000"), // NotFoundClusterNode
    (1036, "22000"), // BadAddressFormat
    (1037, "58000"), // DnsParseError
    (1038, "58000"), // CannotConnectNode
    (1041, "53000"), // TooManyUserConnections
    (1042, "08000"), // AbortedSession
    (1043, "57000"), // AbortedQuery
    (1044, "55000"), // ClosedQuery
    (1045, "58000"), // CannotListenerPort
    (1046, "22000"), // BadBytes
    (1047, "XX000"), // InitPrometheusFailure
    (1049, "22003"), // Overflow
    (1052, "58000"), // TLSConfigurationFailure
    (1053, "42704"), // UnknownSession
    (1057, "22000"), // SHA1CheckFailed
    (1058, "42703"), // UnknownColumn
    (1060, "22000"), // StrParseError
    (1061, "42501"), // IllegalGrant
    (1062, "42501"), // ManagementModePermissionDenied
    (1063, "42501"), // PermissionDenied
    (1064, "22000"), // UnmarshalError
    (1065, "42000"), // SemanticError
    (1066, "28000"), // NeedChangePasswordDenied
    (1067, "XX000"), // UnknownException
    (1068, "XX000"), // TokioError
    (1072, "55000"), // HttpNotFound
    (1074, "22000"), // UnknownFormat
    (1075, "22000"), // UnknownCompressionType
    (1076, "22000"), // InvalidCompressionData
    (1078, "22000"), // InvalidTimezone
    (1079, "22007"), // InvalidDate
    (1080, "22007"), // InvalidTimestamp
    (1081, "42000"), // InvalidClusterKeys
    (1082, "XX000"), // UnknownFragmentExchange
    (1090, "22000"), // GeometryError
    (1101, "XX000"), // TenantIsEmpty
    (1102, "22000"), // IndexOutOfBounds
    (1103, "XX000"), // LayoutError
    (1104, "XX000"), // UnwindError
    (1106, "XX000"), // TableInfoError
    (1107, "58000"), // ReadTableDataError
    (1108, "42000"), // AddColumnExistError
    (1109, "42000"), // DropColumnEmptyError
    (1110, "42000"), // TableWithInternalColumnName
    (1111, "42000"), // ColumnReferencedByIndex
    (1112, "42501"), // LicenceDenied
    (1113, "42704"), // UnknownDatamask
    (1114, "22000"), // UnmatchColumnDataType
    (1115, "42000"), // VirtualColumnError
    (1116, "42000"), // VirtualColumnAlreadyExists
    (1117, "42000"), // ColumnReferencedByComputedColumn
    (1118, "55000"), // UnclusteredTable
    (1119, "42704"), // UnknownCatalog
    (1120, "42000"), // UnknownCatalogType
    (1121, "22000"), // UnmatchMaskPolicyReturnType
    (1122, "57000"), // Timeout
    (1123, "55000"), // Outdated
    (1124, "22003"), // OutofSequenceRange
    (1125, "42000"), // WrongSequenceCount
    (1126, "42704"), // UnknownSequence
    (1127, "55000"), // UnknownQuery
    (1128, "54000"), // VirtualColumnTooMany
    (1129, "55000"), // VirtualColumnIdOutBound
    (1130, "XX000"), // EmptyShareEndpointConfig
    (1131, "42704"), // UnknownRowAccessPolicy
    (1132, "42000"), // AlterTableError
    (1133, "23000"), // ConstraintError
    (1134, "42704"), // UnknownMaskPolicy
    (1135, "21000"), // MultipleSourceRowsMatched
    (1150, "57000"), // QueryKilled
    (1151, "57000"), // QueryCanceledByClient
    (1152, "57000"), // QueryTimeout
    (1153, "57000"), // QueryResultTimeout
    (1154, "53200"), // QueryKilledForMemory
    (1155, "57P01"), // ServerShutdown
    (1201, "22000"), // ParquetFileInvalid
    (1202, "22000"), // InvalidUtf8String
    (1301, "42000"), // TableOptionInvalid
    (1302, "42000"), // TableEngineNotSupported
    (1303, "42000"), // TableSchemaMismatch
    (1401, "XX000"), // LicenseKeyParseError
    (1402, "XX000"), // LicenseKeyInvalid
    (1403, "42000"), // EnterpriseFeatureNotEnable
    (1404, "42000"), // LicenseKeyExpired
    (1503, "42000"), // InvalidRowIdIndex
    (1601, "42000"), // UnsupportedIndex
    (1602, "XX000"), // RefreshIndexError
    (1603, "42000"), // IndexOptionInvalid
    (1701, "58000"), // CloudControlConnectError
    (1702, "42000"), // CloudControlNotEnabled
    (1703, "58000"), // IllegalCloudControlMessageFormat
    (1704, "58000"), // CloudControlNotificationRejected
    (1810, "XX000"), // UDFRuntimeError
    (1901, "58000"), // TantivyError
    (1902, "58000"), // TantivyOpenReadError
    (1903, "42000"), // TantivyQueryParserError
    (1910, "58000"), // ReqwestError
    (2001, "58000"), // MetaServiceError
    (2002, "58000"), // InvalidConfig
    (2003, "58000"), // MetaStorageError
    (2004, "22000"), // InvalidArgument
    (2005, "58000"), // InvalidReply
    (2012, "55000"), // TableNotWritable
    (2013, "55000"), // TableHistoricalDataNotFound
    (2014, "22000"), // DuplicatedUpsertFiles
    (2015, "55000"), // TableAlreadyLocked
    (2016, "55000"), // LeaseExpired
    (2201, "42704"), // UnknownUser
    (2202, "42000"), // UserAlreadyExists
    (2203, "22000"), // IllegalUserInfoFormat
    (2204, "42704"), // UnknownRole
    (2206, "42000"), // InvalidRole
    (2207, "42704"), // UnknownNetworkPolicy
    (2208, "42000"), // NetworkPolicyAlreadyExists
    (2209, "22000"), // IllegalNetworkPolicy
    (2210, "55000"), // NetworkPolicyIsUsedByUser
    (2211, "42704"), // UnknownPasswordPolicy
    (2212, "42000"), // PasswordPolicyAlreadyExists
    (2213, "22000"), // IllegalPasswordPolicy
    (2214, "55000"), // PasswordPolicyIsUsedByUser
    (2215, "28000"), // InvalidPassword
    (2216, "42000"), // RoleAlreadyExists
    (2217, "42000"), // IllegalRole
    (2218, "42000"), // IllegalUser
    (2301, "42000"), // DatabaseAlreadyExists
    (2302, "42P07"), // TableAlreadyExists
    (2303, "40000"), // DatabaseVersionMismatched
    (2306, "42P07"), // ViewAlreadyExists
    (2307, "42000"), // CreateTableWithDropTime
    (2308, "55000"), // UndropTableAlreadyExists
    (2309, "55000"), // UndropTableHasNoHistory
    (2310, "42000"), // CreateDatabaseWithDropTime
    (2312, "55000"), // UndropDbHasNoHistory
    (2313, "42000"), // UndropTableWithNoDropTime
    (2314, "42000"), // DropTableWithDropTime
    (2315, "42000"), // DropDbWithDropTime
    (2316, "42000"), // UndropDbWithNoDropTime
    (2317, "40000"), // TxnRetryMaxTimes
    (2318, "42000"), // CatalogNotSupported
    (2319, "42000"), // CatalogAlreadyExists
    (2320, "42704"), // CatalogNotFound
    (2321, "42000"), // DatamaskAlreadyExists
    (2323, "42000"), // CreateAsDropTableWithoutDropTime
    (2324, "42000"), // RowAccessPolicyAlreadyExists
    (2325, "58000"), // GeneralDbGcFailure
    (2326, "55000"), // UndropTableRetentionGuard
    (2327, "55000"), // TableSnapshotExpired
    (2328, "55000"), // InvalidMaterializedView
    (2329, "42P07"), // MaterializedViewAlreadyExists
    (2330, "42000"), // InvalidTableClone
    (2401, "58000"), // ClusterUnknownNode
    (2402, "XX000"), // ClusterNodeAlreadyExists
    (2403, "55000"), // InvalidWarehouse
    (2404, "53000"), // NoResourcesAvailable
    (2405, "42000"), // WarehouseAlreadyExists
    (2406, "42704"), // UnknownWarehouse
    (2407, "55000"), // WarehouseOperateConflict
    (2408, "55000"), // EmptyNodesForWarehouse
    (2409, "42000"), // WarehouseClusterAlreadyExists
    (2410, "42704"), // WarehouseClusterNotExists
    (2411, "53200"), // MemoryExceedsLimit
    (2501, "42704"), // UnknownStage
    (2502, "42000"), // StageAlreadyExists
    (2503, "22000"), // IllegalUserStageFormat
    (2504, "42000"), // StageFileAlreadyExists
    (2505, "22000"), // IllegalStageFileFormat
    (2506, "42501"), // StagePermissionDenied
    (2507, "42704"), // UnknownFileFormat
    (2508, "22000"), // IllegalFileFormat
    (2509, "42000"), // FileFormatAlreadyExists
    (2510, "42704"), // UnknownConnection
    (2511, "42000"), // IllegalConnection
    (2512, "42000"), // ConnectionAlreadyExists
    (2513, "XX000"), // JiffError
    (2601, "42000"), // IllegalUDFFormat
    (2602, "42883"), // UnknownUDF
    (2603, "42000"), // UdfAlreadyExists
    (2604, "58000"), // UDFServerConnectError
    (2605, "42000"), // UDFSchemaMismatch
    (2606, "42000"), // UnsupportedDataType
    (2607, "22000"), // UDFDataError
    (2611, "42704"), // UnknownTask
    (2612, "42000"), // TaskAlreadyExists
    (2613, "42000"), // TaskTimezoneInvalid
    (2614, "42000"), // TaskCronInvalid
    (2615, "42000"), // TaskScheduleAndAfterConflict
    (2616, "42000"), // TaskWhenConditionNotMet
    (2701, "42000"), // UnknownDatabaseEngine
    (2702, "42000"), // UnknownTableEngine
    (2703, "42000"), // UnsupportedEngineParams
    (2719, "58000"), // ShareStorageError
    (2720, "42000"), // CreateIndexWithDropTime
    (2721, "42000"), // IndexAlreadyExists
    (2722, "42704"), // UnknownIndex
    (2723, "42000"), // DropIndexWithDropTime
    (2724, "42000"), // GetIndexWithDropTime
    (2725, "42000"), // DuplicatedIndexColumnId
    (2726, "42704"), // IndexColumnIdNotFound
    (2730, "42704"), // UnknownStream
    (2731, "42704"), // UnknownStreamId
    (2732, "42000"), // StreamAlreadyExists
    (2733, "22000"), // IllegalStream
    (2735, "42000"), // WithOptionInvalid
    (2740, "42000"), // IllegalDynamicTable
    (2745, "42704"), // UnknownReference
    (2746, "42000"), // ReferenceAlreadyExists
    (2747, "42000"), // IllegalReference
    (2748, "55000"), // ReferenceExpired
    (2750, "42000"), // TagAlreadyExists
    (2751, "42704"), // UnknownTag
    (2752, "42000"), // NotAllowedTagValue
    (2753, "55000"), // TagHasReferences
    (2754, "55000"), // TagHasUnrecognizedReferences
    (2801, "42704"), // UnknownVariable
    (2802, "22000"), // OnlySupportAsciiChars
    (2803, "22000"), // WrongValueForVariable
    (2901, "22000"), // IllegalTenantQuotaFormat
    (2902, "42704"), // TenantQuotaUnknown
    (2903, "53000"), // TenantQuotaExceeded
    (3001, "58000"), // StorageNotFound
    (3002, "42501"), // StoragePermissionDenied
    (3101, "XX000"), // SequenceError
    (3102, "22003"), // AutoIncrementError
    (3113, "42000"), // DictionaryAlreadyExists
    (3114, "42704"), // UnknownDictionary
    (3115, "HV000"), // DictionarySourceError
    (3128, "42000"), // ScriptSemanticError
    (3129, "XX000"), // ScriptExecutionError
    (3130, "42883"), // UnknownProcedure
    (3131, "42000"), // ProcedureAlreadyExists
    (3132, "42000"), // IllegalProcedureFormat
    (3140, "42000"), // InvalidWorkload
    (3141, "42000"), // AlreadyExistsWorkload
    (3142, "42704"), // UnknownWorkload
    (3143, "55000"), // WorkloadOperateConflict
    (3144, "42704"), // UnknownWorkloadQuotas
    (3901, "58000"), // StorageUnavailable
    (3902, "42000"), // StorageUnsupported
    (3903, "58000"), // StorageInsecure
    (3904, "42000"), // DeprecatedIndexFormat
    (3905, "55000"), // InvalidOperation
    (4000, "58000"), // StorageOther
    (4012, "55000"), // NoNeedToCompact
    (4022, "58000"), // CommitTableMetaError
    (4024, "40000"), // OCCRetryFailure
    (4025, "40000"), // TableVersionMismatched
    (4026, "40000"), // StreamVersionMismatched
    (4027, "40000"), // UnresolvableConflict
    (4028, "40000"), // SnapshotTimestampConflict
    (4050, "25000"), // CurrentTransactionIsAborted
    (4051, "25000"), // TransactionNotFound
    (5002, "55000"), // AlreadyStopped
    (5100, "28000"), // AuthenticateFailure
    (5110, "08000"), // SessionTimeout
    (5111, "08000"), // SessionLost
    (5112, "XX000"), // InvalidSessionState
    (5113, "08000"), // SessionNodeLost
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_is_sorted_and_unique() {
        assert!(SERVER_SQL_STATES.windows(2).all(|w| w[0].0 < w[1].0));
    }

    #[test]
    fn maps_known_and_unknown_codes() {
        assert_eq!(server_sql_state(1025), "42P01");
        assert_eq!(server_sql_state(1001), "XX000");
        assert_eq!(server_sql_state(65535), INTERNAL_ERROR);
    }
}
