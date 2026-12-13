"use client";

/** Input controls. Thin wrappers over the classes in components.css; behaviour lives here. */

import { Check, ChevronDown, Minus, Search, X } from "lucide-react";
import { useRef, type ButtonHTMLAttributes, type ReactNode } from "react";

type IconButtonProps = ButtonHTMLAttributes<HTMLButtonElement> & { label: string; pressed?: boolean };

/** Every icon-only button carries a label: it is the tooltip and the accessible name. */
export function IconButton({ label, pressed, className = "", children, ...rest }: IconButtonProps): React.JSX.Element {
  return (
    <button type="button" className={`icon-btn ${className}`} title={label} aria-label={label} aria-pressed={pressed} {...rest}>
      {children}
    </button>
  );
}

/** `count` may be pre-formatted (`1,234+`, `L1-M9-W19`); `countTitle` says what it counts. */
export type SegmentedOption<T extends string> = { value: T; label: ReactNode; count?: number | string; countTitle?: string; icon?: ReactNode };

export function Segmented<T extends string>({ value, options, onChange, label }: { value: T; options: SegmentedOption<T>[]; onChange: (value: T) => void; label: string }): React.JSX.Element {
  return (
    <div className="segmented" role="radiogroup" aria-label={label}>
      {options.map((option) => (
        <button key={option.value} type="button" role="radio" aria-checked={option.value === value} className="segmented__item" onClick={() => onChange(option.value)}>
          {option.icon}
          <span className="segmented__label">{option.label}</span>
          {option.count !== undefined && (
            <span className="segmented__count" title={option.countTitle}>
              {option.count}
            </span>
          )}
        </button>
      ))}
    </div>
  );
}

export function Switch({ checked, onChange, label, disabled }: { checked: boolean; onChange: (checked: boolean) => void; label: string; disabled?: boolean }): React.JSX.Element {
  return <button type="button" role="switch" className="switch" aria-checked={checked} aria-label={label} disabled={disabled} onClick={() => onChange(!checked)} />;
}

export function Checkbox({ checked, onChange, label }: { checked: boolean | "mixed"; onChange: (checked: boolean) => void; label: string }): React.JSX.Element {
  return (
    <button type="button" role="checkbox" className="check" aria-checked={checked} aria-label={label} onClick={() => onChange(checked !== true)}>
      {checked === "mixed" ? <Minus /> : <Check />}
    </button>
  );
}

type SearchFieldProps = {
  value: string;
  onChange: (value: string) => void;
  placeholder: string;
  adornment?: ReactNode;
  autoFocus?: boolean;
  inputRef?: React.RefObject<HTMLInputElement | null>;
  onKeyDown?: (e: React.KeyboardEvent<HTMLInputElement>) => void;
  style?: React.CSSProperties;
};

export function SearchField({ value, onChange, placeholder, adornment, autoFocus, inputRef, onKeyDown, style }: SearchFieldProps): React.JSX.Element {
  const localRef = useRef<HTMLInputElement | null>(null);
  const ref = inputRef ?? localRef;
  return (
    <div className="search" style={style}>
      <Search />
      <input
        ref={ref}
        value={value}
        placeholder={placeholder}
        aria-label={placeholder}
        autoFocus={autoFocus}
        spellCheck={false}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={(e) => {
          if (e.key === "Escape" && value) {
            e.stopPropagation();
            onChange("");
          }
          onKeyDown?.(e);
        }}
      />
      {adornment && <span className="search__adornment">{adornment}</span>}
      {value && (
        <button
          type="button"
          className="search__clear"
          aria-label="Clear"
          onClick={() => {
            onChange("");
            ref.current?.focus();
          }}
        >
          <X />
        </button>
      )}
    </div>
  );
}

/** `style` sizes the wrapper; the chevron is an inline icon beside the native element (L2-M3-W08 D8 ii). */
export function Select<T extends string>({ value, onChange, options, label, style }: { value: T; onChange: (value: T) => void; options: { value: T; label: string }[]; label: string; style?: React.CSSProperties }): React.JSX.Element {
  return (
    <span className="select-wrap" style={style}>
      <select className="select" aria-label={label} value={value} onChange={(e) => onChange(e.target.value as T)}>
        {options.map((o) => (
          <option key={o.value} value={o.value}>
            {o.label}
          </option>
        ))}
      </select>
      <ChevronDown aria-hidden="true" />
    </span>
  );
}
