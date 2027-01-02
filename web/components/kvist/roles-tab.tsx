import { useState } from "react";
import { DatabaseIcon, PlusIcon, RefreshCwIcon, Trash2Icon } from "lucide-react";
import { api, type BranchView, type DatabaseInfo, type RoleInfo } from "northstack";
import { toast } from "sonner";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { formatBytes } from "@/lib/format";
import { ConfirmDialog } from "./confirm-dialog";
import { useOpenDialog } from "./dialogs";
import { GuardedButton } from "./guarded-button";
import { NewDatabaseDialog } from "./new-database-dialog";
import { PanelBoundary, SkeletonRows } from "./panel-boundary";
import { Section } from "./section";
import { isAwake, useLiveQuery } from "./use-live-query";
import { LiveGate } from "./wake-gate";

/** The database that every branch has. Kvist itself connects to it. */
const BUILT_IN = "postgres";

type Request = { kind: "new-database" } | { kind: "delete-database"; database: DatabaseInfo };

type TabProps = { view: BranchView; onRequest: (request: Request) => void };

export function RolesTab({ view }: { view: BranchView }) {
  const branchId = view.branch.id;
  const [request, setRequest] = useState<Request | null>(null);
  const props = { view, onRequest: setRequest };

  return (
    <>
      <LiveGate
        key={branchId}
        views={[view]}
        query={[api.observability.listRoles, { branchId }]}
        reason="Roles and databases are read from a running server."
        action="Wake and show roles"
      >
        <RolesSection view={view} />
        <DatabasesSection {...props} />
      </LiveGate>
      {/* Outside the gate: a branch that falls asleep must not take a half-filled form with it. */}
      {request ? (
        <PanelBoundary fallback={null}>
          <RequestDialog view={view} request={request} onClose={() => setRequest(null)} />
        </PanelBoundary>
      ) : null}
    </>
  );
}

function useRoles(view: BranchView) {
  return useLiveQuery(api.observability.listRoles, { branchId: view.branch.id }, [view]).data.roles;
}

function useDatabases(view: BranchView) {
  return useLiveQuery(api.observability.listDatabases, { branchId: view.branch.id }, [view]).data
    .databases;
}

const HEAD = "h-9 text-xs font-normal text-muted-foreground";

function RolesSection({ view }: { view: BranchView }) {
  const openDialog = useOpenDialog();
  const hasPassword = view.connection.password !== null;
  return (
    <Section
      title="Roles"
      description={
        hasPassword
          ? "Access is per branch, not per role. To cut off access, rotate the branch password."
          : "Access is per branch, not per role. Branches have no password on this server."
      }
      actions={
        hasPassword ? (
          <Button
            variant="outline"
            size="sm"
            onClick={() => openDialog({ kind: "rotate-password", view })}
          >
            <RefreshCwIcon />
            Rotate password
          </Button>
        ) : undefined
      }
    >
      <PanelBoundary fallback={<SkeletonRows rows={2} />}>
        <RoleTable view={view} />
      </PanelBoundary>
    </Section>
  );
}

function RoleTable({ view }: { view: BranchView }) {
  const roles = useRoles(view);
  return (
    <Table>
      <TableHeader>
        <TableRow className="hover:bg-transparent">
          <TableHead className={`pl-4 ${HEAD}`}>Name</TableHead>
          <TableHead className={`w-full ${HEAD}`}>Can</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {roles.map((role) => (
          <TableRow key={role.name} className="h-12">
            <TableCell className="max-w-56 truncate pl-4 font-mono text-xs" title={role.name}>
              {role.name}
            </TableCell>
            <TableCell className="whitespace-normal">
              <RoleAttributes role={role} />
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

function RoleAttributes({ role }: { role: RoleInfo }) {
  const attributes = [
    role.superuser && "Superuser",
    role.canLogin && "Login",
    role.canCreateDb && "Create DB",
    role.replication && "Replication",
  ].filter((label) => label !== false);
  return (
    <div className="flex flex-wrap items-center gap-1">
      {attributes.map((label) => (
        <Badge
          key={label}
          variant="outline"
          className={
            label === "Superuser"
              ? "border-warn/25 bg-warn/10 font-normal text-warn"
              : "font-normal text-muted-foreground"
          }
        >
          {label}
        </Badge>
      ))}
      {attributes.length === 0 ? (
        <span className="text-xs text-muted-foreground">Nothing on its own</span>
      ) : null}
      {role.connectionLimit >= 0 ? (
        <span className="ml-1 text-xs text-muted-foreground tabular-nums">
          max {role.connectionLimit} connections
        </span>
      ) : null}
    </div>
  );
}

function DatabasesSection(props: TabProps) {
  return (
    <Section
      title="Databases"
      description="Separate databases inside this branch. They sleep, wake and roll back together."
      actions={
        <Button
          variant="outline"
          size="sm"
          disabled={!isAwake(props.view)}
          onClick={() => props.onRequest({ kind: "new-database" })}
        >
          <PlusIcon />
          New database
        </Button>
      }
    >
      <PanelBoundary fallback={<SkeletonRows rows={2} />}>
        <DatabaseTable {...props} />
      </PanelBoundary>
    </Section>
  );
}

function DatabaseTable({ view, onRequest }: TabProps) {
  const databases = useDatabases(view);
  return (
    <Table>
      <TableHeader>
        <TableRow className="hover:bg-transparent [&>th]:pr-6">
          <TableHead className={`pl-4 ${HEAD}`}>Name</TableHead>
          <TableHead className={HEAD}>Owner</TableHead>
          <TableHead className={`text-right ${HEAD}`}>Size</TableHead>
          <TableHead className={`hidden sm:table-cell ${HEAD}`}>Encoding</TableHead>
          <TableHead className="w-full">
            <span className="sr-only">Actions</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {databases.map((database) => (
          <TableRow key={database.name} className="h-12 [&>td]:pr-6">
            <TableCell className="max-w-56 pl-4 font-mono text-xs">
              <span className="flex min-w-0 items-center gap-2" title={database.name}>
                <DatabaseIcon className="size-3.5 shrink-0 text-muted-foreground" />
                <span className="truncate">{database.name}</span>
              </span>
            </TableCell>
            <TableCell className="max-w-40 truncate font-mono text-xs text-muted-foreground">
              {database.owner}
            </TableCell>
            <TableCell className="text-right font-mono text-xs tabular-nums">
              {formatBytes(database.sizeBytes)}
            </TableCell>
            <TableCell className="hidden text-xs text-muted-foreground sm:table-cell">
              {database.encoding}
            </TableCell>
            <TableCell className="!pr-3 text-right">
              <GuardedButton
                variant="ghost"
                size="icon-sm"
                aria-label={`Delete database ${database.name}`}
                className="text-muted-foreground hover:text-destructive"
                disabled={!isAwake(view)}
                blockedReason={
                  database.name === BUILT_IN ? "Built in. Kvist itself connects to it." : undefined
                }
                onClick={() => onRequest({ kind: "delete-database", database })}
              >
                <Trash2Icon />
              </GuardedButton>
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  );
}

function RequestDialog({
  view,
  request,
  onClose,
}: {
  view: BranchView;
  request: Request;
  onClose: () => void;
}) {
  const roles = useRoles(view);
  const databases = useDatabases(view);
  switch (request.kind) {
    case "new-database":
      return (
        <NewDatabaseDialog
          view={view}
          taken={databases.map((database) => database.name)}
          owners={roles.map((role) => role.name)}
          onClose={onClose}
        />
      );
    case "delete-database":
      return <DeleteDatabaseDialog view={view} database={request.database} onClose={onClose} />;
  }
}

function DeleteDatabaseDialog({
  view,
  database,
  onClose,
}: {
  view: BranchView;
  database: DatabaseInfo;
  onClose: () => void;
}) {
  const remove = api.observability.deleteDatabase.useMutation({
    onSuccess: () => {
      onClose();
      toast.success(`Deleted database ${database.name}`);
    },
  });
  return (
    <ConfirmDialog
      open
      onOpenChange={(open) => !open && onClose()}
      title={`Delete database ${database.name}?`}
      description={
        <>
          <p>
            This removes every table in it, {formatBytes(database.sizeBytes)} in total, and
            disconnects anyone using it. Other branches keep their copy.
          </p>
          <p>Capture a snapshot of {view.branch.slug} first if you may want it back.</p>
        </>
      }
      confirmLabel="Delete database"
      pendingLabel="Deleting…"
      destructive
      pending={remove.isPending}
      error={remove.error?.message}
      onConfirm={() => remove.mutate({ branchId: view.branch.id, name: database.name })}
    />
  );
}
