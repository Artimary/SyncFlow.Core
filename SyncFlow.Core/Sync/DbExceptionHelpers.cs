// using System;
// using Microsoft.EntityFrameworkCore;

// namespace SyncFlow.Core.Sync
// {
//     internal static class DbExceptionHelpers
//     {
//         public static bool IsDuplicateKeyException(Exception? ex)
//         {
//             if (ex is null) return false;

//             // Unwrap common wrapper
//             if (ex is DbUpdateException && ex.InnerException is not null)
//                 ex = ex.InnerException;

//             while (ex != null)
//             {
//                 var t = ex.GetType();
//                 var typeName = t.Name;

//                 // Npgsql.PostgresException -> SqlState == "23505"
//                 if (string.Equals(typeName, "PostgresException", StringComparison.Ordinal))
//                 {
//                     var sqlStateProp = t.GetProperty("SqlState");
//                     if (sqlStateProp?.GetValue(ex) is string sqlState && sqlState == "23505")
//                         return true;
//                 }

//                 // System.Data.SqlClient.SqlException / Microsoft.Data.SqlClient.SqlException -> Number == 2627/2601
//                 if (string.Equals(typeName, "SqlException", StringComparison.Ordinal))
//                 {
//                     var numberProp = t.GetProperty("Number");
//                     if (numberProp?.GetValue(ex) is int code && (code == 2627 || code == 2601))
//                         return true;
//                 }

//                 ex = ex.InnerException;
//             }

//             return false;
//         }
//     }
// }