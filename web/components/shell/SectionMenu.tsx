"use client";

/**
 * SectionMenu — the nav's sections on a phone, behind one menu button.
 *
 * Renders: `shell/Dropdown` with a three-line button, and the landing plus the
 * built sections as full-width rows; the current one on spot in team ink.
 * Every row stays a link: on a match page "Partidos" is the way back to the
 * list.
 * Props: `items`, built by `PillNav` from `NAV_ITEMS`.
 * Data:  none.
 *
 * Added 29 Dec 2026, at the author's request: under 840px the bar only had the
 * site name and the season, so a phone could not reach the Laboratorio from it.
 */

import Link from "next/link";

import { landing } from "@/lib/labels";

import { Dropdown } from "./Dropdown";

export interface SectionLink {
  key: string;
  label: string;
  href: string;
  current: boolean;
}

export function SectionMenu({ items }: { items: SectionLink[] }) {
  return (
    <Dropdown
      label={landing.sectionMenu}
      tone="icon"
      align="right"
      width={220}
      trigger={
        <svg viewBox="0 0 18 14" width="18" height="14" aria-hidden="true" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round">
          <path d="M1 1h16M1 7h16M1 13h16" />
        </svg>
      }
    >
      {(close) => (
        <ul className="flex flex-col gap-0.5 p-1.5 text-[16px]">
          {items.map((item) => (
            <li key={item.key}>
              <Link
                href={item.href}
                onClick={close}
                aria-current={item.current ? "page" : undefined}
                className={`block rounded-row px-4 py-3 transition-colors ${
                  item.current ? "bg-spot font-semibold text-team" : "font-medium text-ink hover:bg-panel focus-visible:bg-panel"
                }`}
              >
                {item.label}
              </Link>
            </li>
          ))}
        </ul>
      )}
    </Dropdown>
  );
}
