import Link from "next/link";
import { formatCents, shortId } from "@/lib/format";
import type { BalanceRow } from "@/lib/ledger/read-model";
import { MoneyForm } from "./MoneyForm";

export function AccountCard({ account }: { readonly account: BalanceRow }) {
  return (
    <article className="card account-card">
      <div className="account-card__top">
        <div>
          <h3>{account.owner}</h3>
          <p className="muted mono">{shortId(account.accountId)}</p>
        </div>
        <p className="account-card__balance">{formatCents(account.balanceCents)}</p>
      </div>

      <div className="account-card__forms">
        <MoneyForm accountId={account.accountId} kind="deposit" />
        <MoneyForm accountId={account.accountId} kind="withdraw" />
      </div>

      <Link className="text-link" href={`/accounts/${account.accountId}`}>
        View ledger →
      </Link>
    </article>
  );
}
