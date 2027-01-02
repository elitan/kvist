import { useState, type FormEvent } from "react";
import { api, type BranchView } from "northstack";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { FormError } from "./confirm-dialog";

/** Postgres cuts longer names off silently. */
const MAX_NAME_BYTES = 63;

function nameProblem(name: string, taken: string[]): string | undefined {
  if (taken.includes(name)) return `A database named ${name} already exists.`;
  if (new TextEncoder().encode(name).length > MAX_NAME_BYTES) {
    return `Postgres allows ${MAX_NAME_BYTES} bytes at most.`;
  }
  return undefined;
}

export function NewDatabaseDialog({
  view,
  taken,
  owners,
  onClose,
}: {
  view: BranchView;
  taken: string[];
  owners: string[];
  onClose: () => void;
}) {
  const [raw, setRaw] = useState("");
  const [owner, setOwner] = useState("postgres");
  const create = api.observability.createDatabase.useMutation({
    onSuccess: ({ name }) => {
      onClose();
      toast.success(`Created database ${name}`);
    },
  });
  const name = raw.trim();
  // The new name joins the list just before this dialog closes.
  const problem = create.isPending ? undefined : nameProblem(name, taken);

  function submit(event: FormEvent) {
    event.preventDefault();
    if (name && !problem) create.mutate({ branchId: view.branch.id, name, owner });
  }

  return (
    <Dialog open onOpenChange={(open) => !open && onClose()}>
      <DialogContent className="sm:max-w-md">
        <form onSubmit={submit} className="flex min-w-0 flex-col gap-5">
          <DialogHeader>
            <DialogTitle className="text-base">New database on {view.branch.slug}</DialogTitle>
            <DialogDescription>
              An empty database next to the ones already on this branch.
            </DialogDescription>
          </DialogHeader>
          <div className="flex flex-col gap-2">
            <Label htmlFor="new-database-name">Name</Label>
            <Input
              id="new-database-name"
              value={raw}
              onChange={(event) => setRaw(event.target.value)}
              placeholder="analytics"
              autoComplete="off"
              autoCapitalize="off"
              spellCheck={false}
              aria-invalid={problem !== undefined}
              aria-describedby={problem ? "new-database-name-problem" : undefined}
              className="font-mono"
              autoFocus
              required
            />
            {problem ? (
              <p id="new-database-name-problem" role="alert" className="text-xs text-destructive">
                {problem}
              </p>
            ) : null}
          </div>
          <div className="flex flex-col gap-2">
            <Label htmlFor="new-database-owner">Owner</Label>
            <Select value={owner} onValueChange={setOwner}>
              <SelectTrigger id="new-database-owner" className="w-full font-mono text-sm">
                <SelectValue />
              </SelectTrigger>
              <SelectContent position="popper">
                {owners.map((name) => (
                  <SelectItem key={name} value={name} className="font-mono">
                    {name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <FormError message={create.error?.message} />
          <DialogFooter>
            <Button type="button" variant="outline" size="sm" onClick={onClose}>
              Cancel
            </Button>
            <Button
              type="submit"
              size="sm"
              disabled={create.isPending || name === "" || problem !== undefined}
            >
              {create.isPending ? "Creating…" : "Create database"}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  );
}
