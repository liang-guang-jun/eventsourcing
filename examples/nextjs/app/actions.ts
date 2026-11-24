"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { AggregateNotFoundError } from "eventsourcing";
import { Account, InsufficientFundsError } from "@/lib/ledger/domain";
import { getLedgerSystem, type LedgerSystem } from "@/lib/ledger/system";

export interface ActionState {
  error?: string;
  success?: string;
}

function parseCents(value: FormDataEntryValue | null, allowZero = false): number | null {
  if (value === null) {
    return null;
  }
  const text = String(value).trim();
  if (!/^\d+(\.\d{1,2})?$/.test(text)) {
    return null;
  }
  const [whole, fraction = ""] = text.split(".");
  const cents = Number(whole) * 100 + Number(fraction.padEnd(2, "0"));
  if (!Number.isSafeInteger(cents)) {
    return null;
  }
  if (allowZero ? cents < 0 : cents <= 0) {
    return null;
  }
  return cents;
}

function messageOf(error: unknown): string {
  if (error instanceof InsufficientFundsError) {
    return "Insufficient funds for this withdrawal.";
  }
  if (error instanceof AggregateNotFoundError) {
    return "Account not found.";
  }
  if (error instanceof Error) {
    return error.message;
  }
  return "Something went wrong.";
}

async function settleReadModels(
  system: LedgerSystem,
  lastNotificationId: number | undefined,
): Promise<void> {
  if (lastNotificationId === undefined) {
    return;
  }
  await Promise.allSettled([
    system.waitForProjection(lastNotificationId),
    system.waitForAudit(lastNotificationId),
  ]);
}

function revalidateAll(accountId?: string): void {
  revalidatePath("/");
  revalidatePath("/activity");
  if (accountId) {
    revalidatePath(`/accounts/${accountId}`);
  }
}

export async function createAccountAction(
  _state: ActionState,
  formData: FormData,
): Promise<ActionState> {
  const owner = String(formData.get("owner") ?? "").trim();
  const initial = parseCents(formData.get("initial"), true);

  if (!owner) {
    return { error: "Please enter an owner name." };
  }
  if (owner.length > 80) {
    return { error: "Owner name must be 80 characters or fewer." };
  }
  if (initial === null) {
    return { error: "Initial balance must be a non-negative amount with up to 2 decimals." };
  }

  let account: Account;
  try {
    const system = await getLedgerSystem();
    account = Account.create({ owner, balanceCents: initial });
    const recordings = await system.ledger.save(account);
    await settleReadModels(system, recordings.at(-1)?.notification.id);
    revalidateAll(account.id);
  } catch (error) {
    return { error: messageOf(error) };
  }

  redirect(`/accounts/${account.id}`);
}

export async function depositAction(_state: ActionState, formData: FormData): Promise<ActionState> {
  return changeBalance(formData, "deposit");
}

export async function withdrawAction(
  _state: ActionState,
  formData: FormData,
): Promise<ActionState> {
  return changeBalance(formData, "withdraw");
}

async function changeBalance(
  formData: FormData,
  kind: "deposit" | "withdraw",
): Promise<ActionState> {
  const accountId = String(formData.get("accountId") ?? "").trim();
  const amountCents = parseCents(formData.get("amount"));

  if (!accountId) {
    return { error: "Missing account." };
  }
  if (amountCents === null) {
    return { error: "Amount must be greater than zero with up to 2 decimals." };
  }

  try {
    const system = await getLedgerSystem();
    const account = await system.ledger.repository.get<Account>(accountId);
    if (kind === "deposit") {
      account.deposit({ amountCents });
    } else {
      account.withdraw({ amountCents });
    }
    const recordings = await system.ledger.save(account);
    await settleReadModels(system, recordings.at(-1)?.notification.id);
    revalidateAll(accountId);
    return {
      success: kind === "deposit" ? "Deposit recorded." : "Withdrawal recorded.",
    };
  } catch (error) {
    return { error: messageOf(error) };
  }
}
