import { TestBed } from '@angular/core/testing';
import { MAT_DIALOG_DATA, MatDialogRef } from '@angular/material/dialog';
import { provideTranslateService, TranslateService } from '@ngx-translate/core';
import { describe, expect, it, vi } from 'vitest';
import { BisyncResyncModalComponent } from './bisync-resync-modal.component';

describe('BisyncResyncModalComponent', () => {
  it.each([
    [undefined, 'path1'],
    [' none ', 'path1'],
    [' NEWER ', 'newer'],
    ['unrecognized', null],
  ])('confirms only a valid mode for preference %s', (preference, expected) => {
    const close = vi.fn();
    TestBed.configureTestingModule({
      imports: [BisyncResyncModalComponent],
      providers: [
        provideTranslateService(),
        { provide: MatDialogRef, useValue: { close } },
        {
          provide: MAT_DIALOG_DATA,
          useValue: {
            target: 'Daily',
            options: { backendName: 'NAS', path1: '/local', path2: 'drive:folder', dryRun: true },
            preference,
          },
        },
      ],
    });
    const translate = TestBed.inject(TranslateService);
    translate.setTranslation('en-US', {
      modals: {
        bisyncResync: { warning: 'May overwrite file versions and bypasses conflict handling.' },
      },
    });
    translate.use('en-US');

    const fixture = TestBed.createComponent(BisyncResyncModalComponent);
    fixture.detectChanges();
    const host = fixture.nativeElement as HTMLElement;
    expect(host.textContent).toContain('Daily (NAS)');
    expect(host.textContent).toContain('/local');
    expect(host.textContent).toContain('drive:folder');
    expect(host.textContent).toContain('modals.bisyncResync.dryRun');
    expect(host.textContent).toContain(
      'May overwrite file versions and bypasses conflict handling.'
    );
    const button = host.querySelector<HTMLButtonElement>('button[data-tone="warn"]');
    expect(button?.disabled).toBe(expected === null);
    button?.click();
    if (expected === null) expect(close).not.toHaveBeenCalled();
    else expect(close).toHaveBeenCalledExactlyOnceWith(expected);
  });
});
