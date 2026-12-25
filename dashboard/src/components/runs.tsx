"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useState, useTransition } from "react";

import { formatDuration, formatRunning } from "@/lib/format";
import { filterQuery, type RunFilter, type RunPage } from "@/lib/views";

import { Filters } from "./filters";
import { Problem } from "./problem";
import { Status } from "./status";
import { useNow, When } from "./time";
import { getJson, useLive } from "./use-live";

/** The filters and the list of runs. */
export function Runs({ filter, initial, problem }: { filter: RunFilter; initial: RunPage | null; problem: string | null }) {
  const router = useRouter();
  const [loading, startLoading] = useTransition();
  const go = (next: RunFilter): void => startLoading(() => router.push(`/${filterQuery(next)}`));
  const query = filterQuery(filter);
  return (
    <>
      <Filters key={`filters${query}`} filter={filter} types={types(initial)} onChange={go} />
      <div className="results" aria-busy={loading}>
        <List key={`list${query}`} filter={filter} initial={initial} problem={problem} />
      </div>
    </>
  );
}

const types = (page: RunPage | null): string[] => [...new Set(page?.runs.map((r) => r.workflowType))].sort();

function List({ filter, initial, problem }: { filter: RunFilter; initial: RunPage | null; problem: string | null }) {
  const [page, setPage] = useState(initial);
  const live = useLive(async (signal) => setPage(await getJson<RunPage>(`/api/runs${filterQuery(filter)}`, signal)), {
    active: true,
    problem,
  });
  return (
    <>
      {live.problem && <Problem message={live.problem} since={page?.now} onRetry={live.refresh} />}
      {page && (page.runs.length > 0 ? <Table page={page} /> : <Empty filter={filter} />)}
      {page && (filter.page ?? page.nextPage) && (
        <nav className="pages" aria-label="Pages">
          {filter.page && <Link href={`/${filterQuery({ ...filter, page: undefined })}`}>Back to the newest</Link>}
          {page.nextPage && <Link href={`/${filterQuery({ ...filter, page: page.nextPage })}`}>Older runs</Link>}
        </nav>
      )}
    </>
  );
}

function Table({ page }: { page: RunPage }) {
  const now = useNow(page.now);
  return (
    <div className="scroll">
      <table className="runs">
        <caption className="hidden">Runs, newest first</caption>
        <thead>
          <tr>
            <th scope="col">Workflow id</th>
            <th scope="col">Type</th>
            <th scope="col">Status</th>
            <th scope="col">Started</th>
            <th scope="col" className="number">
              Duration
            </th>
            <th scope="col" className="number">
              Events
            </th>
          </tr>
        </thead>
        <tbody>
          {page.runs.map((run) => (
            <tr key={run.runId}>
              <th scope="row">
                <Link href={`/runs/${run.runId}`} prefetch={false}>
                  {run.workflowId}
                </Link>
              </th>
              <td>{run.workflowType}</td>
              <td>
                <Status state={run.status} />
                {run.status === "running" && run.cancelRequested && <span className="quiet"> stopping</span>}
              </td>
              <td>
                <When iso={run.createdAt} />
              </td>
              <td className="number">
                {run.closedAt
                  ? formatDuration(Date.parse(run.closedAt) - Date.parse(run.createdAt))
                  : formatRunning(now - Date.parse(run.createdAt))}
              </td>
              <td className="number">{run.events}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Empty({ filter }: { filter: RunFilter }) {
  const filtered = Object.values(filter).some((v) => v !== undefined);
  return (
    <div className="empty">
      {filtered ? (
        <>
          <h2>No run matches these filters</h2>
          <p>
            <Link href="/">Show all runs</Link>
          </p>
        </>
      ) : (
        <>
          <h2>There are no runs yet</h2>
          <p>Start a workflow with the SDK. It shows up here within two seconds.</p>
        </>
      )}
    </div>
  );
}
