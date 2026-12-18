import { TestBed } from '@angular/core/testing';
import { MAT_DIALOG_DATA, MatDialogRef } from '@angular/material/dialog';
import { provideTranslateService, TranslateService } from '@ngx-translate/core';
import { describe, expect, it, vi } from 'vitest';
import { By } from '@angular/platform-browser';
import { MatSelect } from '@angular/material/select';
import { BisyncResyncModalComponent } from './bisync-resync-modal.component';

describe('BisyncResyncModalComponent', () => {
  it.each([
    [undefined, 'path1', true],
    ['', 'path1', false],
    [' none ', 'path1', true],
    [' NEWER ', 'newer', true],
    ['unrecognized', null, false],
    [null, null, true],
  ])('confirms only a valid mode for preference %s', (preference, expected, dryRun) => {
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
            options: {
              backendName: 'NAS',
              backendRevision: 'revision',
              path1: '/local',
              path2: 'drive:folder',
              dryRun,
            },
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
    expect(host.textContent).toContain(
      dryRun ? 'modals.bisyncResync.dryRun' : 'modals.bisyncResync.liveRun'
    );
    expect(host.querySelector('app-alert-banner')?.classList.contains('warning')).toBe(true);
    expect(host.textContent).toContain(
      'May overwrite file versions and bypasses conflict handling.'
    );
    const button = host.querySelector<HTMLButtonElement>('button[data-tone="warn"]');
    expect(button?.disabled).toBe(expected === null);
    button?.click();
    if (expected === null) {
      expect(close).not.toHaveBeenCalled();
      fixture.debugElement
        .query(By.directive(MatSelect))
        .triggerEventHandler('selectionChange', { value: 'path2' });
      fixture.detectChanges();
      expect(button?.disabled).toBe(false);
      button?.click();
      expect(close).toHaveBeenCalledExactlyOnceWith('path2');
    } else {
      expect(close).toHaveBeenCalledExactlyOnceWith(expected);
    }
  });
});
