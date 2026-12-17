import { ChangeDetectionStrategy, Component, inject, signal } from '@angular/core';
import { MatButtonModule } from '@angular/material/button';
import { MAT_DIALOG_DATA, MatDialogModule, MatDialogRef } from '@angular/material/dialog';
import { BISYNC_RESYNC_MODES, BisyncResyncMode, BisyncResyncOptions } from '@app/types';
import { TranslatePipe } from '@ngx-translate/core';
import { BisyncResyncModeComponent } from '../../components/bisync-resync-mode/bisync-resync-mode.component';

export interface BisyncResyncDialogData {
  target: string;
  options: BisyncResyncOptions;
  preference: unknown;
}

@Component({
  selector: 'app-bisync-resync-modal',
  changeDetection: ChangeDetectionStrategy.OnPush,
  imports: [MatButtonModule, MatDialogModule, TranslatePipe, BisyncResyncModeComponent],
  templateUrl: './bisync-resync-modal.component.html',
  styleUrl: '../../../styles/_shared-modal.scss',
})
export class BisyncResyncModalComponent {
  protected readonly data = inject<BisyncResyncDialogData>(MAT_DIALOG_DATA);
  private readonly dialog =
    inject<MatDialogRef<BisyncResyncModalComponent, BisyncResyncMode>>(MatDialogRef);
  private readonly preference =
    typeof this.data.preference === 'string'
      ? this.data.preference.trim().toLowerCase()
      : this.data.preference;
  protected readonly mode = signal<BisyncResyncMode | null>(
    this.preference === undefined || this.preference === '' || this.preference === 'none'
      ? 'path1'
      : (BISYNC_RESYNC_MODES.find(mode => mode === this.preference) ?? null)
  );

  confirm(): void {
    const mode = this.mode();
    if (mode) this.dialog.close(mode);
  }
}
