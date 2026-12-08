import type { Pool, RowDataPacket } from "mysql2/promise";
import type { Scope } from "../../../../packages/internal-protocol/src/identity.ts";

export async function workspaceStatus(pool: Pool, scope: Scope) {
  const keys = [scope.tenantId, scope.workspaceId];
  const [queues] = await pool.execute<RowDataPacket[]>(
    `SELECT queue_name AS queue,COUNT(*) AS outstanding,
            GREATEST(0,TIMESTAMPDIFF(SECOND,MIN(available_at),UTC_TIMESTAMP(6))) AS oldestSeconds
     FROM event_work WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND status<>'done'
     GROUP BY queue_name ORDER BY queue_name`, keys,
  );
  const [risks] = await pool.execute<RowDataPacket[]>(
    `SELECT (SELECT COUNT(*) FROM ticket_actions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND state='unknown') AS unknownTicketEffects,
            (SELECT COUNT(*) FROM notice_deliveries WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND state='unknown') AS unknownNotices,
            (SELECT COUNT(*) FROM recovery_restrictions WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND protected_at IS NULL) AS unprotectedRestrictions,
            (SELECT COUNT(*) FROM semantic_assessments WHERE tenant_id=UUID_TO_BIN(?) AND workspace_id=UUID_TO_BIN(?) AND status='exhausted') AS exhaustedAssessments`,
    [...keys, ...keys, ...keys, ...keys],
  );
  return { queues, ...risks[0] };
}
